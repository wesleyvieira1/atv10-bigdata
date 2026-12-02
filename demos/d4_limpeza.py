"""D4 — Limpeza.

Quem remove o que ficou velho? No PostgreSQL: page pruning (oportunista, por
página) e VACUUM (por tabela). Mostramos, com números:
  * bloat crescendo com UPDATEs;
  * uma transação longa impedindo o VACUUM de limpar ("dead but not yet removable");
  * VACUUM liberando o espaço para REUSO sem encolher o arquivo;
  * VACUUM FULL reescrevendo a tabela (o arquivo encolhe);
  * line pointers virando REDIRECT/UNUSED numa cadeia HOT;
  * freeze: idade do relfrozenxid antes/depois e tuplas marcadas como congeladas.
"""
import re

from labkit import Session, banner, step, note, out, table, heap_items, reset_metrics, record


def vacuum_detail(sess, table_name):
    """Texto do INFO 'finished vacuuming ...<tabela>' emitido pelo último VACUUM VERBOSE."""
    for n in reversed(sess.notices):
        if n.startswith(f'finished vacuuming "lab.public.{table_name}"'):
            return n
    return ''


def vac_int(text, pattern):
    m = re.search(pattern, text)
    return int(m.group(1)) if m else None

banner("D4 — Limpeza: quem remove as versões velhas, e quando?")
reset_metrics("D4")
s = Session("A")
H = Session("longa")   # a "transação esquecida aberta"

N = 100_000


def stats(label: str):
    s.x("SELECT pg_stat_force_next_flush()", quiet=True)
    rows = s.x("""SELECT p.table_len, p.tuple_count, p.dead_tuple_count,
       round(p.dead_tuple_percent::numeric, 1) AS dead_pct,
       round(p.free_percent::numeric, 1) AS free_pct,
       u.n_dead_tup, i.leaf_pages AS pk_folhas,
       round(i.avg_leaf_density::numeric, 1) AS pk_densidade
  FROM pgstattuple('d4') p, pgstatindex('d4_pkey') i,
       pg_stat_user_tables u WHERE u.relname = 'd4'""", quiet=True)
    return (label, *rows[0])


history = []
COLS = ["momento", "table_len (B)", "vivas", "mortas", "% morto", "% livre",
        "n_dead_tup", "folhas pk", "densid. pk"]

step("1. Tabela com 100 mil leituras, autovacuum desligado nela")
s.x("DROP TABLE IF EXISTS d4")
s.x("""CREATE TABLE d4 (id int PRIMARY KEY, estacao text, ts timestamptz, temp real, obs text)
  WITH (autovacuum_enabled = off)""")
s.x(f"""INSERT INTO d4
SELECT g, 'A' || (300 + g % 100), '2026-01-01'::timestamptz + g * interval '1 h',
       20 + (g % 150) / 10.0, repeat('x', 40)
  FROM generate_series(1, {N}) g""")
s.x("VACUUM (ANALYZE) d4")
history.append(stats("0. carga inicial + VACUUM"))
table(COLS, history)

step("2. Duas rodadas de UPDATE em todas as linhas (correção de +0.1 °C)")
s.x("UPDATE d4 SET temp = temp + 0.1")
s.x("UPDATE d4 SET temp = temp + 0.1")
history.append(stats("1. após 2×UPDATE (sem vacuum)"))
table(COLS, history)
note("""Cada UPDATE gravou uma versão nova de CADA linha (fillfactor 100: sem espaço na página →
nada de HOT; a versão nova vai para outra página e o índice ganha entrada nova).
O arquivo triplicou (conta M da seção 1.1). Repare: pgstattuple acha 100 mil mortas, não 200 mil.
O 2º UPDATE, ao visitar páginas cheias, fez *page pruning* e já removeu as mortas da 1ª
rodada (virou '% livre'). n_dead_tup (200 mil) é só um contador estatístico: não enxerga
o pruning. Para medir bloat de verdade, use pgstattuple, não pg_stat_user_tables.""")

step("3. Uma transação longa segura o horizonte do VACUUM")
H.x("BEGIN ISOLATION LEVEL REPEATABLE READ")
H.x("SELECT count(*) FROM d4")
s.x("UPDATE d4 SET temp = temp + 0.1 WHERE id <= 50000")
longa = s.x("""SELECT application_name, state, backend_xmin, age(backend_xmin) AS idade_do_snapshot,
       now() - xact_start AS aberta_ha
  FROM pg_stat_activity WHERE backend_xmin IS NOT NULL AND pid <> pg_backend_pid()""")
s.x("VACUUM (VERBOSE) d4")
history.append(stats("2. VACUUM c/ txn longa aberta"))
table(COLS, history)
v1 = vacuum_detail(s, "d4")
record("D4", long_txn_backend_xmin=int(str(longa[0][2])),
       vacuum_with_long_txn_cutoff=vac_int(v1, r"removable cutoff: (\d+)"),
       vacuum_with_long_txn_not_removable=vac_int(v1, r"(\d+) are dead but not yet removable"))
note("""Leia o INFO acima: 'removable cutoff' é o backend_xmin da sessão 'longa' e as 50 mil
versões criadas depois dela aparecem como 'dead but not yet removable'. Só o que era
mais velho que o snapshot dela pôde ser limpo. É exatamente o mecanismo de bloat/wraparound
das seções 2.3–2.4: uma sessão 'idle in transaction' trava a limpeza do banco inteiro.""")

step("4. A transação longa termina → o VACUUM consegue limpar")
H.x("COMMIT")
s.x("VACUUM (VERBOSE) d4")
v2 = vacuum_detail(s, "d4")
record("D4", vacuum_after_commit_removed=vac_int(v2, r"tuples: (\d+) removed"),
       vacuum_after_commit_not_removable=vac_int(v2, r"(\d+) are dead but not yet removable"))
history.append(stats("3. VACUUM após fechar a txn"))
table(COLS, history)
note("""dead_tuple_count → 0, mas table_len NÃO diminuiu: o espaço virou '% livre' dentro das
páginas e foi registrado no Free Space Map para reuso. VACUUM comum não devolve espaço ao SO
(exceto páginas vazias no fim do arquivo). O índice também não encolhe: a densidade das folhas
da pk caiu (entradas removidas deixam buracos que serão reusados por chaves da mesma faixa).""")

step("5. Prova do reuso: mais uma rodada de UPDATE não faz o arquivo crescer")
s.x("UPDATE d4 SET temp = temp + 0.1")
history.append(stats("4. novo UPDATE reusa o espaço"))
table(COLS, history)

step("6. VACUUM FULL reescreve a tabela (lock ACCESS EXCLUSIVE) e o arquivo encolhe")
before = s.one("SELECT pg_relation_filepath('d4')")
s.x("VACUUM (FULL, VERBOSE) d4")
after = s.one("SELECT pg_relation_filepath('d4')")
history.append(stats("5. VACUUM FULL"))
table(COLS, history)
record("D4", vacuum_full_new_relfilenode=before != after)
out(f"arquivo antes: {before}   depois: {after}  (relfilenode novo: a tabela foi copiada)")
note("""O arquivo voltou ao tamanho da carga inicial e o índice voltou a 274 folhas. n_dead_tup
continua 100000: VACUUM FULL não atualiza esse contador — mais um motivo para medir com pgstattuple.""")
note("""VACUUM FULL bloqueia leituras e escritas durante a cópia. Em produção usa-se pg_repack
(extensão) — e o PostgreSQL 19 traz o comando REPACK nativo citado na seção 2.4.""")

step("7. Pruning numa cadeia HOT: line pointers viram REDIRECT e UNUSED")
s.x("DROP TABLE IF EXISTS d4_hot")
s.x("CREATE TABLE d4_hot (estacao text, ts timestamptz, temp real) WITH (autovacuum_enabled = off)")
s.x("CREATE INDEX ON d4_hot (estacao, ts)")
s.x("INSERT INTO d4_hot VALUES ('A320', '2026-11-20 10:00+00', 27.9)")
for t in (28.4, 28.9, 29.4):
    s.x(f"UPDATE d4_hot SET temp = {t}", quiet=True)
out("(três HOT updates: 27.9 → 28.4 → 28.9 → 29.4)")
pre = heap_items(s, "d4_hot", 0)
s.x("VACUUM d4_hot")
post = heap_items(s, "d4_hot", 0)
FLAGS = {0: "UNUSED", 1: "NORMAL", 2: "REDIRECT", 3: "DEAD"}
record("D4", hot_chain_before=[FLAGS[r[2]] for r in pre], hot_chain_after=[FLAGS[r[2]] for r in post],
       redirect_target=post[0][1])
note("""lp 1 virou REDIRECT para o lp da versão viva: o índice continua apontando para (0,1) e
chega à versão certa sem ter sido alterado. As versões intermediárias viraram UNUSED
(espaço devolvido à página). É o 'lp 1 → lp 2' da última linha da tabela da seção 2.2.""")

step("8. Freeze: a idade do relfrozenxid e o bit de 'congelada'")
for _ in range(3000):        # 3000 transações de escrita = 3000 XIDs consumidos
    s.one("SELECT pg_current_xact_id()")
age_before = s.x("""SELECT c.relname, c.relfrozenxid, age(c.relfrozenxid) AS idade,
       current_setting('vacuum_freeze_min_age')     AS freeze_min_age,
       current_setting('autovacuum_freeze_max_age') AS freeze_max_age
  FROM pg_class c WHERE c.relname = 'd4_hot'""")
heap_items(s, "d4_hot", 0)
s.x("VACUUM (FREEZE, VERBOSE) d4_hot")
age_after = s.x("SELECT c.relname, c.relfrozenxid, age(c.relfrozenxid) AS idade FROM pg_class c WHERE c.relname = 'd4_hot'")
frozen = heap_items(s, "d4_hot", 0)
live = [r for r in frozen if r[2] == 1][0]
record("D4", age_before_freeze=age_before[0][2], age_after_freeze=age_after[0][2],
       live_tuple_frozen=(live[7] & 0x0300) == 0x0300)
note("""Depois do VACUUM FREEZE a tupla viva tem XMIN_FROZEN (XMIN_COMMITTED|XMIN_INVALID ao
mesmo tempo, desde a 9.4): é 'mais velha que qualquer XID' e não pode sumir no wraparound.
relfrozenxid avançou e a idade da tabela caiu para ~0.""")
s.x("""-- monitorar_wraparound.sql (seção 2.3 da aula)
SELECT datname, age(datfrozenxid) AS idade,
       round(100 * age(datfrozenxid) / 2147483648.0, 4) AS pct_do_limite
  FROM pg_database ORDER BY idade DESC""")

record("D4", history=[dict(zip(["momento", "table_len", "live", "dead", "dead_pct", "free_pct",
                                  "n_dead_tup", "pk_leaf_pages", "pk_density"], map(str, h)))
                       for h in history])

step("Resumo D4")
note("""Quem limpa: page pruning (oportunista) + VACUUM/autovacuum. O VACUUM só remove o que
nenhum snapshot ainda pode ver; ele devolve espaço à PÁGINA (reuso), não ao disco.
Encolher o arquivo exige reescrever (VACUUM FULL / pg_repack / REPACK no 19).
Freeze é a outra metade do trabalho do VACUUM: sem ele, o wraparound apaga linhas vivas.""")
H.close()
s.close()
