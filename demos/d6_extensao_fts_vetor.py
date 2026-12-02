"""D6 — Uma extensão: busca textual (tsvector + GIN), com anexo vetorial (pgvector/HNSW).

Perguntas da aula: onde o índice mora? Ele é atualizado junto com o dado?
Teste: grave e busque imediatamente — na mesma transação, em outra sessão antes
e depois do COMMIT, após ROLLBACK, e 500 vezes seguidas medindo 'misses'.
"""
import random
import time

from labkit import Session, banner, step, note, out, table, pretty_bytes, reset_metrics, record

banner("D6 — Busca textual no PostgreSQL: o índice mora no próprio banco?")
reset_metrics("D6")
A = Session("A")
B = Session("B")

step("1. Corpus: materiais de aula, tsvector gerado (config 'portuguese') + GIN")
A.x("DROP TABLE IF EXISTS materiais")
A.x("""CREATE TABLE materiais (
    id     bigserial PRIMARY KEY,
    titulo text NOT NULL,
    corpo  text NOT NULL,
    tsv    tsvector GENERATED ALWAYS AS (
             setweight(to_tsvector('portuguese', titulo), 'A') ||
             setweight(to_tsvector('portuguese', corpo),  'B')) STORED
) WITH (autovacuum_enabled = off)""")
A.x("CREATE INDEX materiais_tsv ON materiais USING gin (tsv) WITH (fastupdate = on)")

random.seed(42)
temas = ["derivadas", "integrais", "particionamento", "índices", "replicação", "vácuo",
         "transações", "séries temporais", "vetores", "grafos", "compressão", "consultas"]
verbos = ["explica", "compara", "demonstra", "resume", "aprofunda", "revisa"]
objs = ["tabelas no PostgreSQL", "árvores B", "logs de escrita", "estações meteorológicas",
        "consultas por faixa", "o planejador de custo", "a memória compartilhada", "páginas de 8 KB"]
docs = []
for i in range(5000):
    t = random.choice(temas)
    docs.append((f"Aula {i}: {t}",
                 f"Este material {random.choice(verbos)} {t} e {random.choice(objs)}; "
                 f"inclui exercícios sobre {random.choice(temas)} e {random.choice(objs)}."))
with A.conn.cursor() as cur:
    cur.executemany("INSERT INTO materiais (titulo, corpo) VALUES (%s, %s)", docs)
A.x("VACUUM (ANALYZE) materiais")
A.x("SELECT count(*) AS documentos FROM materiais")
A.x("SELECT titulo, tsv FROM materiais WHERE id = 1")
note("""O tsvector guarda lexemas normalizados (stemming português: 'consultas' → 'consult',
'exercícios' → 'exercíci'),
posições e pesos (A = título, B = corpo). Stopwords ('e', 'sobre', 'no') somem.""")

step("2. Onde o índice mora: uma relação comum, com arquivo, páginas e WAL próprios")
where = A.x("""SELECT c.relname, am.amname AS metodo_de_acesso, pg_relation_filepath(c.oid) AS arquivo,
       pg_size_pretty(pg_relation_size(c.oid)) AS tamanho
  FROM pg_class c JOIN pg_am am ON am.oid = c.relam
 WHERE c.relname IN ('materiais_tsv', 'materiais_pkey')""")
bufs = A.x("""SELECT count(*) AS paginas_do_indice_no_buffer_pool
  FROM pg_buffercache WHERE relfilenode = pg_relation_filenode('materiais_tsv')""")
A.x("""SELECT pending_head, pending_tail, n_pending_pages, n_pending_tuples, n_entry_pages,
       n_data_pages, n_entries FROM gin_metapage_info(get_raw_page('materiais_tsv', 0))""")
record("D6", index_location={r[0]: {"am": r[1], "file": r[2]} for r in where},
       gin_pages_in_shared_buffers=bufs[0][0],
       table_file=A.one("SELECT pg_relation_filepath('materiais')"))
note("""Mesmo diretório base/ que a tabela, mesmo buffer pool, mesmo WAL: o GIN é um método de
acesso (pg_am) como o B-tree. Não há processo externo (contraste: mongot/Lucene no MongoDB).
n_entries = lexemas distintos; cada um aponta para uma posting list/tree de TIDs.""")

Q = "SELECT id, titulo FROM materiais WHERE tsv @@ websearch_to_tsquery('portuguese', 'wraparound congelamento')"

step("3. Grave e busque imediatamente — na MESMA transação")
A.x("BEGIN")
A.x("""INSERT INTO materiais (titulo, corpo) VALUES
  ('Wraparound do XID', 'Congelamento de tuplas pelo VACUUM evita o wraparound do contador de 32 bits')""")
A.x("SET LOCAL enable_seqscan = off")
plan_same = A.x("EXPLAIN (COSTS OFF) " + Q)
same_txn = A.x(Q)
note("Visível para a própria transação, via índice (Bitmap Index Scan em materiais_tsv).")

step("4. Outra sessão, ANTES do COMMIT de A")
before_commit = B.x(Q)
note("B não vê: a entrada já está no GIN, mas o heap diz que o xmin de A não comitou.")
pend1 = A.x("""SELECT n_pending_tuples FROM gin_metapage_info(get_raw_page('materiais_tsv', 0))""")[0][0]
note("""Com fastupdate, a inserção foi para a pending list do GIN (uma 'mini-LSM' dentro do índice):
gravada já, em páginas do índice protegidas pelo WAL — não num processo à parte.""")

step("5. COMMIT de A → B busca imediatamente")
A.x("COMMIT")
after_commit = B.x(Q)
note("Visível no exato instante do COMMIT: índice e dado ficam visíveis atomicamente.")

step("6. ROLLBACK: o documento some do resultado da busca")
A.x("BEGIN")
A.x("""INSERT INTO materiais (titulo, corpo) VALUES ('Rascunho descartado', 'wraparound congelamento rascunho')""")
in_rb_txn = A.x(Q)
A.x("ROLLBACK")
after_rb = A.x(Q)
pend2 = A.x("""SELECT n_pending_tuples FROM gin_metapage_info(get_raw_page('materiais_tsv', 0))""")[0][0]
record("D6", same_txn_plan_uses_gin=any("materiais_tsv" in r[0] for r in plan_same),
       same_txn_hits=[r[1] for r in same_txn], other_session_before_commit_hits=len(before_commit),
       other_session_after_commit_hits=[r[1] for r in after_commit],
       hits_inside_rollback_txn=len(in_rb_txn), hits_after_rollback=[r[1] for r in after_rb],
       pending_after_insert=pend1, pending_after_rollback=pend2)
note("""A entrada do rascunho continua fisicamente no índice (n_pending_tuples não diminuiu),
mas aponta para uma tupla com xmin abortado: o heap filtra. Quem limpa é o VACUUM —
o FTS herda o MVCC e o VACUUM do motor (seção 11, ideia 3).""")

step("7. 500 ciclos 'grava em A, COMMIT, busca em B na hora': quantas vezes B não achou?")
misses = 0
lat = []
for i in range(500):
    word = f"termo{i:04d}x"
    A.one(f"INSERT INTO materiais (titulo, corpo) VALUES ('Ciclo {i}', '{word} teste imediato') RETURNING id")
    t0 = time.perf_counter()
    found = B.one(f"SELECT count(*) FROM materiais WHERE tsv @@ to_tsquery('portuguese', '{word}')")
    lat.append((time.perf_counter() - t0) * 1000)
    misses += (found != 1)
lat.sort()
table(["ciclos", "misses (não achou logo após o COMMIT)", "latência mediana da busca (ms)", "p99 (ms)"],
      [(500, misses, round(lat[250], 3), round(lat[494], 3))])
record("D6", cycles=500, misses=misses, search_ms_median=lat[250], search_ms_p99=lat[494])
note("""Zero misses: consistência índice ↔ dado é transacional (mesmo COMMIT).
Contraste com a aula: MongoDB (mongot via change streams) é eventual; Cassandra SAI é síncrono
só localmente.""")

step("8. Custo da consistência: a pending list cresce e é incorporada em lote")
pl0 = A.x("""SELECT n_pending_pages, n_pending_tuples FROM gin_metapage_info(get_raw_page('materiais_tsv', 0))""")[0]
merged = A.x("SELECT gin_clean_pending_list('materiais_tsv') AS paginas_incorporadas")[0][0]
pl1 = A.x("""SELECT n_pending_pages, n_pending_tuples, n_entries FROM gin_metapage_info(get_raw_page('materiais_tsv', 0))""")[0]
record("D6", pending_before_clean={"pages": pl0[0], "tuples": pl0[1]}, pages_merged=merged,
       pending_after_clean={"pages": pl1[0], "tuples": pl1[1]})
A.x("SELECT pg_stat_force_next_flush()", quiet=True)
A.x("SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 'materiais'")
A.x("VACUUM materiais")
note("""A pending list é esvaziada por gin_clean_pending_list, VACUUM/autovacuum ou ao passar de
gin_pending_list_limit (4 MB). Quem paga é quem estiver por perto (até um INSERT pode pagar a
incorporação) — mesma 'faxina' do motor, no mesmo nó.""")

step("9. Ranking: ts_rank com pesos (não é BM25)")
rank = A.x("""SELECT id, titulo, round(ts_rank(tsv, q)::numeric, 4) AS rank
  FROM materiais, websearch_to_tsquery('portuguese', 'particionamento tabelas') q
 WHERE tsv @@ q ORDER BY rank DESC, id LIMIT 5""")
record("D6", rank_top=[float(r[2]) for r in rank])
note("""ts_rank usa frequência no documento e pesos, sem estatísticas globais (IDF): não é BM25.
Para ranking estilo Lucene dentro do PostgreSQL há AMs de extensão (p.ex. pg_search/ParadeDB).""")

# =====================================================================================
banner("D6b (anexo) — Busca vetorial com pgvector: o mesmo teste")
step("10. HNSW dentro do banco: mesma transação, mesmo WAL, mesmo MVCC")
A.x("DROP TABLE IF EXISTS dias")
A.x("CREATE TABLE dias (dia date PRIMARY KEY, emb vector(3)) WITH (autovacuum_enabled = off)")
A.x("""INSERT INTO dias
SELECT d::date,
       ARRAY[(20 + 6 * sin(i / 58.0)) / 40, (70 + 15 * cos(i / 58.0)) / 100, (i % 7) / 7.0]::vector
  FROM generate_series('2025-01-01'::date, '2025-12-31', '1 day') WITH ORDINALITY AS t(d, i)""")
A.x("CREATE INDEX dias_hnsw ON dias USING hnsw (emb vector_l2_ops) WITH (m = 16, ef_construction = 64)")
vidx = A.x("""SELECT c.relname, am.amname, pg_relation_filepath(c.oid), pg_size_pretty(pg_relation_size(c.oid))
  FROM pg_class c JOIN pg_am am ON am.oid = c.relam WHERE c.relname = 'dias_hnsw'""")
VQ = "SELECT dia, round((emb <-> '[0.99,0.99,0.99]')::numeric, 4) AS dist FROM dias ORDER BY emb <-> '[0.99,0.99,0.99]' LIMIT 3"
A.x("BEGIN")
A.x("INSERT INTO dias VALUES ('2026-11-20', '[0.99,0.99,0.99]')")
A.x("SET LOCAL enable_seqscan = off")
vplan = A.x("EXPLAIN (COSTS OFF) " + VQ)
v_same = A.x(VQ)
B.x("SET enable_seqscan = off")
v_before = B.x(VQ)
note("B, antes do COMMIT, não vê o vizinho exato (dist 0): o nó já está no grafo HNSW, o heap filtra.")
A.x("COMMIT")
v_after = B.x(VQ)
note("Após o COMMIT, B o encontra na hora: o índice vetorial também é transacional.")
A.x("DELETE FROM dias WHERE dia = '2026-11-20'")
v_del = B.x(VQ)
vst = A.x("""SELECT tuple_count, dead_tuple_count FROM pgstattuple('dias')""")[0]


def top(rows):
    return [str(r[0]) for r in rows]


record("D6", vector={"index_am": vidx[0][1], "plan_uses_hnsw": any("dias_hnsw" in r[0] for r in vplan),
                     "same_txn_top": top(v_same), "other_before_commit_top": top(v_before),
                     "other_after_commit_top": top(v_after), "after_delete_top": top(v_del),
                     "dead_tuples_after_delete": vst[1]})
note("""O DELETE deixou o nó morto DENTRO do grafo até o VACUUM: a busca ANN visita o vizinho morto
e o descarta depois (filtro por visibilidade após o ANN, como diz a seção 10). Com muitas
mortas, o 'top-k' pode vir com menos de k resultados — por isso o pgvector 0.8 tem
hnsw.iterative_scan. Mesmo motor, mesmas virtudes (atomicidade) e mesmos custos (VACUUM).""")
A.x("VACUUM dias")

step("Resumo D6")
note("""Onde o índice mora: em páginas do próprio banco (GIN / HNSW são métodos de acesso em pg_am),
no mesmo buffer pool, protegidas pelo mesmo WAL, replicadas como qualquer tabela.
Atualizado junto com o dado? Sim, na mesma transação: visível exatamente no COMMIT,
invisível após ROLLBACK, 0 misses em 500 ciclos de grava-e-busca.
Custo: compete pelos mesmos recursos do nó e herda o VACUUM (entradas mortas ficam no índice).""")
A.close()
B.close()
