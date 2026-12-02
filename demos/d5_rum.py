"""D5 — Posição RUM (seção 1.1): medir as três amplificações.

U (update): bytes de WAL + páginas sujas por byte lógico alterado, em 3 cenários
            (HOT, não-HOT por falta de espaço, não-HOT por coluna indexada),
            com e sem full-page images. Também /proc/<pid>/io do backend.
M (memória/espaço): bytes físicos ÷ bytes lógicos numa série temporal de 1 M
            leituras; efeito do padding; B-tree × BRIN.
R (leitura): páginas tocadas ÷ linhas retornadas (bytes lidos ÷ bytes úteis) em
            consulta pontual e por faixa de tempo, via EXPLAIN (ANALYZE, BUFFERS).
"""
import json

from labkit import Session, banner, step, note, out, table, pretty_bytes, reset_metrics, record

banner("D5 — Medindo R, U e M no PostgreSQL")
reset_metrics("D5")
s = Session("A")
s.x("SET max_parallel_workers_per_gather = 0", quiet=True)   # contagem de buffers sem workers
BLK = 8192


def explain_json(sql: str) -> dict:
    plan = s.one(f"EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) {sql}")
    return plan[0]


def proc_io() -> dict:
    txt = s.one("SELECT pg_read_file('/proc/' || pg_backend_pid() || '/io')")
    return {k: int(v) for k, v in (l.split(": ") for l in txt.strip().splitlines())}


def blocks(node: dict) -> int:
    return sum(node.get(k, 0) for k in ("Shared Hit Blocks", "Shared Read Blocks"))


# =========================================================================== U
step("U — amplificação de escrita de um UPDATE de 4 bytes (temp real) ou 8 bytes (ts)")
for name, ff in (("u_ff70", 70), ("u_ff100", 100)):
    s.x(f"DROP TABLE IF EXISTS {name}", quiet=True)
    s.x(f"""CREATE TABLE {name} (id int PRIMARY KEY, estacao text, ts timestamptz, temp real, obs text)
          WITH (fillfactor = {ff}, autovacuum_enabled = off)""", quiet=True)
    s.x(f"CREATE INDEX ON {name} (estacao, ts)", quiet=True)
    s.x(f"""INSERT INTO {name} SELECT g, 'A' || (300 + g % 100),
           '2026-01-01'::timestamptz + g * interval '1 h', 20 + (g % 150) / 10.0, repeat('x', 40)
           FROM generate_series(1, 20000) g""", quiet=True)
    s.x(f"VACUUM (ANALYZE) {name}", quiet=True)
out("Duas tabelas iguais (20 mil linhas, pk + índice (estacao, ts)): fillfactor 70 e 100.")
s.x("""SELECT relname, reloptions, pg_relation_size(oid) / 8192 AS paginas
  FROM pg_class WHERE relname IN ('u_ff70', 'u_ff100') ORDER BY 1""")

SCEN = [
    ("HOT: temp, ff=70, logo após CHECKPOINT", "u_ff70", "temp = temp + 0.1", 4, True),
    ("HOT: temp, ff=70, regime (sem checkpoint)", "u_ff70", "temp = temp + 0.1", 4, False),
    ("não-HOT: temp, ff=100 (página cheia)", "u_ff100", "temp = temp + 0.1", 4, False),
    ("não-HOT: ts indexado, ff=70", "u_ff70", "ts = ts + interval '1 s'", 8, False),
]
res = []
for label, tbl, setexpr, logical, ckpt in SCEN:
    if ckpt:
        s.x("CHECKPOINT", quiet=True)
    s.x("SELECT pg_stat_force_next_flush()", quiet=True)
    hot0 = s.one(f"SELECT n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = '{tbl}'")
    io0 = proc_io()
    # 1 em cada 10 linhas, espalhadas por todas as páginas
    sql = f"UPDATE {tbl} SET {setexpr} WHERE id % 10 = 0"
    p = explain_json(sql)
    io1 = proc_io()
    s.x("SELECT pg_stat_force_next_flush()", quiet=True)
    hot1 = s.one(f"SELECT n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = '{tbl}'")
    pl = p["Plan"]
    rows = pl["Plans"][0]["Actual Rows"]        # o nó ModifyTable reporta 0; as linhas vêm do filho
    walb, fpi, dirt = pl["WAL Bytes"], pl["WAL FPI"], pl["Shared Dirtied Blocks"]
    u_wal = walb / (rows * logical)
    u_tot = (walb + dirt * BLK) / (rows * logical)
    res.append((label, rows, hot1 - hot0, pl["WAL Records"], fpi, walb, round(walb / rows),
                dirt, round(u_wal), round(u_tot), io1["wchar"] - io0["wchar"]))
    out(f"[A]=> EXPLAIN (ANALYZE, BUFFERS, WAL) {sql}   -- {label}")
table(["cenário", "linhas", "HOT", "WAL rec", "FPI", "WAL bytes", "WAL B/linha",
       "págs sujas", "U (só WAL)", "U (WAL+págs)", "wchar /proc"], res, max_width=45)
note("""U (só WAL) = bytes de WAL ÷ bytes lógicos alterados (4 B de temp ou 8 B de ts por linha).
U (WAL+págs) soma as páginas sujas que o checkpointer ainda vai gravar (8 KB cada) —
é o custo físico total de cada correção de temperatura. No 2º cenário as páginas já estavam sujas
desde o checkpoint anterior (0 novas): o custo de gravá-las foi pago no 1º e é amortizado
entre todas as mudanças até o próximo checkpoint — por isso checkpoints raros reduzem U.
wchar = bytes que o PRÓPRIO backend escreveu via write() (/proc/<pid>/io). Não bate 1:1 com o
WAL: parte dele é gravada em segundo plano pelo walwriter, então o wchar varia entre execuções
(de ~metade até ~todo o WAL). A medida estável de U é o 'WAL Bytes' do EXPLAIN.""")

# =========================================================================== M
step("M — amplificação de espaço numa série temporal de 1 milhão de leituras")
s.x("DROP TABLE IF EXISTS serie, serie_ordenada", quiet=True)
s.x("""CREATE TABLE serie (estacao text, ts timestamptz, temp real, umid smallint)
  WITH (autovacuum_enabled = off)""")
s.x("""INSERT INTO serie
SELECT 'A' || (300 + g % 100),                               -- 100 estações
       '2025-01-01'::timestamptz + (g / 100) * interval '1 h',   -- 10 000 horas
       20 + 8 * sin((g / 100) / 24.0 * 2 * pi()) + (g % 100) / 50.0,
       60 + ((g / 100) % 30)
  FROM generate_series(0, 999999) g      -- uma hora de cada vez, todas as estações""")
note("100 estações × 10 000 horas, inseridas em ordem de tempo (como numa ingestão real).")
s.x("""CREATE TABLE serie_ordenada (ts timestamptz, temp real, umid smallint, estacao text)
  WITH (autovacuum_enabled = off)""")
s.x("INSERT INTO serie_ordenada SELECT ts, temp, umid, estacao FROM serie")
s.x("CREATE INDEX serie_btree_est_ts ON serie (estacao, ts)")
s.x("CREATE INDEX serie_btree_ts ON serie (ts)")
s.x("CREATE INDEX serie_brin_ts ON serie USING brin (ts)")
s.x("VACUUM (ANALYZE) serie, serie_ordenada")
logical = s.one("""SELECT sum(octet_length(estacao) + 8 + 4 + 2) FROM serie""")
rows = s.x(f"""SELECT 'dados lógicos (estacao+ts+temp+umid)' AS objeto, {logical}::bigint AS bytes
UNION ALL SELECT 'heap  serie (estacao,ts,temp,umid)', pg_relation_size('serie')
UNION ALL SELECT 'heap  serie_ordenada (ts,temp,umid,estacao)', pg_relation_size('serie_ordenada')
UNION ALL SELECT 'btree (estacao, ts)', pg_relation_size('serie_btree_est_ts')
UNION ALL SELECT 'btree (ts)', pg_relation_size('serie_btree_ts')
UNION ALL SELECT 'brin  (ts)', pg_relation_size('serie_brin_ts')""", show=False)
table(["objeto", "bytes", "tamanho", "÷ lógico"],
      [(o, b, pretty_bytes(b), f"{b / logical:.3f}×") for o, b in rows], max_width=50)
heap, heap_ord, bt1, bt2, brin = (r[1] for r in rows[1:])
s.x("""SELECT avg(lp_len) AS bytes_medios_por_tupla
  FROM heap_page_items(get_raw_page('serie', 0)) UNION ALL
SELECT avg(lp_len) FROM heap_page_items(get_raw_page('serie_ordenada', 0))""")
note(f"""M (só heap) = {heap / logical:.2f}×: 24 B de cabeçalho + 4 B de line pointer + padding por linha
para 18 B úteis. Reordenar colunas (8 B → 4 B → 2 B → texto) tirou 3 B de padding interno
(lp_len 46 → 43), mas o heap ficou com {heap_ord / logical:.2f}×: cada tupla é alinhada a 8 B
(MAXALIGN), então 46 e 43 viram 48 B. Ganho só aparece quando cruza um múltiplo de 8.
Com o B-tree (estacao, ts): M = {(heap + bt1) / logical:.2f}×. Com BRIN no lugar de um B-tree em ts,
o índice custa {pretty_bytes(brin)} contra {pretty_bytes(bt2)}: {bt2 / brin:,.0f}× menor (alavanca de M da Fig. 1).""")

# =========================================================================== R
step("R — amplificação de leitura: páginas tocadas por resultado")
ALL_IDX = ["serie_btree_est_ts", "serie_btree_ts", "serie_brin_ts"]
QUERIES = [   # (rótulo, índice que fica visível, desligar, consulta)
    ("pontual (estacao, ts) · B-tree", "serie_btree_est_ts", "seqscan bitmapscan",
     "SELECT * FROM serie WHERE estacao = 'A320' AND ts = '2025-06-01 10:00+00'"),
    ("1 dia, todas as estações · B-tree(ts)", "serie_btree_ts", "seqscan bitmapscan",
     "SELECT * FROM serie WHERE ts >= '2025-06-01' AND ts < '2025-06-02'"),
    ("1 dia, todas as estações · BRIN(ts)", "serie_brin_ts", "seqscan",
     "SELECT * FROM serie WHERE ts >= '2025-06-01' AND ts < '2025-06-02'"),
    ("1 dia, todas as estações · seq scan", None, "",
     "SELECT * FROM serie WHERE ts >= '2025-06-01' AND ts < '2025-06-02'"),
    ("1 estação, 1 ano · B-tree(estacao,ts)", "serie_btree_est_ts", "seqscan bitmapscan",
     "SELECT * FROM serie WHERE estacao = 'A320' AND ts >= '2025-01-01' AND ts < '2026-01-01'"),
]
note("""Para isolar cada método de acesso, cada consulta roda numa transação que faz DROP INDEX
dos outros índices e termina em ROLLBACK (DDL transacional: nada é perdido).""")
rres = []
for label, keep, off, sql in QUERIES:
    s.x("BEGIN", quiet=True)
    for idx in ALL_IDX:
        if idx != keep:
            s.x(f"DROP INDEX {idx}", quiet=True)
    for o in off.split():
        s.x(f"SET LOCAL enable_{o} = off", quiet=True)
    p = explain_json(sql)
    s.x("ROLLBACK", quiet=True)
    pl = p["Plan"]
    nrows = pl["Actual Rows"]
    blks = blocks(pl)
    node = pl["Node Type"] + (f" ({pl['Index Name']})" if "Index Name" in pl else "")
    if pl.get("Plans"):
        node += " ← " + pl["Plans"][0]["Node Type"] + f" ({pl['Plans'][0].get('Index Name', '')})"
    rres.append((label, node, nrows, blks, f"{blks * BLK / max(nrows, 1) / 18:,.0f}×",
                 round(p["Execution Time"], 2)))
s.x("RESET ALL", quiet=True)
table(["consulta", "plano", "linhas", "páginas", "R (B lidos ÷ B úteis)", "ms"], rres, max_width=60)
note("""R = (páginas × 8192) ÷ (linhas × 18 B úteis). Ponto: raiz → interno → folha do B-tree + 1 página
de heap para 1 linha — o mesmo raciocínio do 'R ≈ 300×' da seção 1.1, maior aqui porque a linha
útil tem só 18 B (lá eram 100 B). Faixa por tempo: os dois índices só funcionam porque o heap
está na ordem do tempo (correlação de ts = 1, abaixo). O B-tree(ts) lê ~as 16 páginas do dia;
o BRIN lê o bloco de 128 páginas (pages_per_range) que contém o dia: R pior (25× vs 4×),
com um índice 280× menor. É a troca R ↔ M da conjectura RUM, medida. Já 1 estação em 1 ano tem 1 linha a cada
100 no heap: cada linha cai numa página diferente e R sobe. Quem decide R é a correlação física
entre a ordem do heap e o filtro — daí particionar/CLUSTER por estação se essa for a consulta.""")
corr = s.x("""SELECT attname, round(correlation::numeric, 3) AS correlacao_fisica
  FROM pg_stats WHERE tablename = 'serie' AND attname IN ('ts', 'estacao')""")

UKEYS = ["hot_after_checkpoint", "hot_steady", "nonhot_full_page", "nonhot_indexed_col"]
record("D5",
       U={k: {"rows": r[1], "hot": r[2], "wal_records": r[3], "fpi": r[4], "wal_bytes": r[5],
              "dirtied": r[7], "u_wal": r[8], "u_total": r[9], "wchar": r[10]} for k, r in zip(UKEYS, res)},
       M={"logical": int(logical), "heap": heap, "heap_reordered": heap_ord, "btree_est_ts": bt1,
          "btree_ts": bt2, "brin_ts": brin},
       R={k: {"plan": r[1], "rows": r[2], "pages": r[3], "ms": r[5]} for k, r in
          zip(["point_btree", "day_btree_ts", "day_brin", "day_seqscan", "station_year_btree"], rres)},
       correlation={r[0]: float(r[1]) for r in corr})

step("Posição no triângulo RUM (medida, não estimada)")
hot_u = res[1][9]
nonhot_u = res[2][9]
pt = rres[0]
table(["eixo", "medição", "leitura"], [
    ("R", f"pontual: {pt[3]} págs p/ 1 linha ({pt[4]}); dia: B-tree {rres[1][4]}, BRIN {rres[2][4]}, seq {rres[3][4]}",
     "barato: índices variados + otimizador por custo"),
    ("U", f"HOT ≈ {hot_u}× ; não-HOT ≈ {nonhot_u}× (WAL + páginas)",
     "caro: linha inteira nova + índices + WAL + FPI"),
    ("M", f"heap {heap / logical:.2f}× ; heap+B-tree {(heap + bt1) / logical:.2f}× ; + bloat (D4: 3×)",
     "caro: cabeçalho de 24 B por versão e versões mortas"),
], max_width=80)
note("""Conclusão: o PostgreSQL fica perto do vértice R (configuração típica: heap + B-tree) e paga em
U e M, como na Figura 1. As alavancas medidas aqui deslocam o ponto: fillfactor<100 + HOT
reduzem U (22× vs 782×); BRIN reduz M pagando em R (24 kB vs 6,5 MB; 133 vs 20 páginas);
VACUUM em dia evita que M cresça com o tempo (D4).""")
s.close()
