"""D3 — Concorrência e versões.

Reproduz a tabela das sessões A e B da seção 2.2 (27.9 → 28.4), mostra onde
fica a versão antiga (mesma página do heap, cadeia HOT), o ROLLBACK que
"não desfaz nada" e o que acontece com DOIS escritores em READ COMMITTED e
REPEATABLE READ, incluindo o lost update de aplicação e sua correção.
"""
import threading

from labkit import Session, banner, step, note, out, table, heap_items, wait_until, reset_metrics, record

INFO_HOT_UPDATED, INFO_HEAP_ONLY, INFO_LOCK_ONLY = 0x4000, 0x8000, 0x0080

banner("D3 — Concorrência e versões: o que B vê e onde mora a versão antiga")
reset_metrics("D3")

A = Session("A")
B = Session("B")
O = Session("obs")   # observador "de fora", sempre em autocommit

KEY = "estacao = 'A320' AND ts = '2026-11-20 10:00+00'"
SEL = f"SELECT ctid, xmin, xmax, temp FROM inmet3 WHERE {KEY}"


def setup():
    O.x("DROP TABLE IF EXISTS inmet3", quiet=True)
    O.x("""CREATE TABLE inmet3 (estacao text, ts timestamptz, temp real, umid smallint)
        WITH (autovacuum_enabled = off, fillfactor = 90)""", quiet=True)
    O.x("CREATE INDEX inmet3_estacao_ts ON inmet3 (estacao, ts)", quiet=True)
    O.x("INSERT INTO inmet3 VALUES ('A320', '2026-11-20 10:00+00', 27.9, 78)", quiet=True)


setup()
out("Tabela inmet3 recriada com uma linha: (A320, 2026-11-20 10:00, 27.9). Índice em (estacao, ts).")
heap_items(O, "inmet3", 0)

# ---------------------------------------------------------------- parte 1
step("Parte 1 — o roteiro t1..t7 da seção 2.2")
out("t1")
A.x("BEGIN")
xa = A.x("SELECT pg_current_xact_id() AS xid_de_A")[0][0]
out("t2")
B.x("BEGIN ISOLATION LEVEL REPEATABLE READ")
snap = B.x("SELECT pg_current_snapshot() AS snapshot_de_B")[0][0]
note(f"""Formato xmin:xmax:xip = {snap}. O XID de A ({xa}) é ≥ xmax do snapshot, logo é "futuro"
para B (quando a txn mais nova em andamento é ≥ xmax, ela nem precisa constar em xip).
Na aula o exemplo é 205:206:205 — mesma regra: invisível porque não estava comitada em t2.""")
out("t3")
A.x(f"UPDATE inmet3 SET temp = 28.4 WHERE {KEY}")
out("t4")
t4 = B.x(SEL)[0]
note("B leu a versão antiga SEM esperar: o xmax está preenchido, mas pertence a uma txn em andamento.")
out("[raio-X no meio da transação: as DUAS versões convivem na mesma página]")
mid = heap_items(O, "inmet3", 0)
out("t5")
A.x("COMMIT")
out("t6")
t6 = B.x(SEL)[0]
note("B ainda vê 27.9: em REPEATABLE READ o snapshot é o do primeiro comando (t2).")
C = Session("C")
t6c = C.x(SEL)[0]
note("Uma sessão nova (READ COMMITTED, snapshot novo) já vê 28.4.")
out("t7")
B.x("COMMIT")
t7 = B.x(SEL)[0]
record("D3", xid_A=int(xa), snapshot_B=str(snap),
       t4_B=[str(t4[0]), int(t4[1]), int(t4[2]), t4[3]],
       t6_B_repeatable_read=[str(t6[0]), t6[3]], t6_C_new_session=[str(t6c[0]), t6c[3]],
       t7_B_after_commit=[str(t7[0]), t7[3]],
       mid_txn_versions=[{"lp": r[0], "xmin": int(r[4]), "xmax": int(r[5]), "ctid": str(r[6]),
                          "hot_updated": bool((r[8] or 0) & INFO_HOT_UPDATED),
                          "heap_only": bool((r[8] or 0) & INFO_HEAP_ONLY)} for r in mid])

step("Parte 1b — onde está a versão antiga? (Figura 2 com dados reais)")
heap_items(O, "inmet3", 0)
note("""lp 1 = versão ANTIGA: xmax = XID de A, flag HOT_UPDATED, t_ctid aponta para (0,2).
lp 2 = versão NOVA: HEAP_ONLY (nenhum índice aponta direto para ela).
A linha INTEIRA foi copiada para mudar 4 bytes de temp.""")
hot_idx = O.x("SELECT itemoffset, ctid FROM bt_page_items('inmet3_estacao_ts', 1)")
note("""O índice continua com UMA entrada, apontando para (0,1): foi um HOT update
(coluna indexada não mudou e havia espaço na página). A leitura pelo índice segue a cadeia t_ctid.""")
O.x(f"SET enable_seqscan = off")
plan = O.x(f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT temp FROM inmet3 WHERE {KEY}")
via_idx = O.x(SEL)[0]
record("D3", hot_index_ctids=[str(r[1]) for r in hot_idx], hot_plan_first_line=plan[0][0],
       hot_read_via_index=[str(via_idx[0]), via_idx[3]])
O.x("RESET enable_seqscan")

# ---------------------------------------------------------------- parte 2
step("Parte 2 — ROLLBACK: nada é desfeito fisicamente")
A.x("BEGIN")
xr = A.x("SELECT pg_current_xact_id() AS xid")[0][0]
A.x(f"UPDATE inmet3 SET temp = 99.9 WHERE {KEY}")
A.x("ROLLBACK")
rb_items = heap_items(O, "inmet3", 0)
rb_status = O.x(f"SELECT pg_xact_status('{xr}'::xid8) AS status")[0][0]
rb_vis = O.x(SEL)[0]
record("D3", rollback_status=rb_status, rollback_visible_temp=rb_vis[3],
       rollback_tuple_physically_present=any(str(r[4]) == str(xr) for r in rb_items))
note(f"""A tupla com 99.9 (xmin = {xr}) está na página, mas o pg_xact diz 'aborted': é invisível.
O rollback foi instantâneo (um bit no pg_xact); o resíduo fica para o VACUUM (D4).""")

# ---------------------------------------------------------------- parte 3
step("Parte 3 — update NÃO-HOT: mudar a coluna indexada (ts) cria entrada nova no índice")
O.x(f"UPDATE inmet3 SET ts = ts + interval '1 second' WHERE {KEY}")
nonhot_idx = O.x("SELECT itemoffset, ctid, data FROM bt_page_items('inmet3_estacao_ts', 1)")
O.x("SELECT pg_stat_force_next_flush()", quiet=True)
st = O.x("SELECT n_tup_upd, n_tup_hot_upd, n_dead_tup FROM pg_stat_user_tables WHERE relname = 'inmet3'")[0]
record("D3", nonhot_index_entries=len(nonhot_idx), nonhot_n_tup_upd=st[0], nonhot_n_tup_hot_upd=st[1])
O.x(f"UPDATE inmet3 SET ts = ts - interval '1 second' WHERE estacao = 'A320'")  # volta o valor

# ---------------------------------------------------------------- parte 4
def blocked_update(sess: Session, sql: str, result: dict):
    result["r"] = sess.try_x(sql)


def two_writers(level: str):
    setup()
    step(f"Parte 4 — dois escritores na mesma linha, B em {level}")
    A.x("BEGIN")
    A.x(f"UPDATE inmet3 SET temp = temp + 0.5 WHERE {KEY}")
    B.x(f"BEGIN ISOLATION LEVEL {level}")
    B.x("SELECT temp FROM inmet3 WHERE " + KEY)
    bpid = B.one("SELECT pg_backend_pid()")
    res: dict = {}
    t = threading.Thread(target=blocked_update,
                         args=(B, f"UPDATE inmet3 SET temp = temp + 0.5 WHERE {KEY}", res))
    t.start()
    blocked = wait_until(lambda: O.one(f"SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = {bpid}"))
    out("[obs] enquanto isso, B está parado esperando:")
    act = O.x(f"""SELECT pid, state, wait_event_type, wait_event, pg_blocking_pids(pid) AS bloqueado_por,
       left(query, 45) AS query
  FROM pg_stat_activity WHERE pid = {bpid}""")
    lk = O.x(f"""SELECT locktype, transactionid, mode, granted FROM pg_locks
 WHERE pid = {bpid} AND NOT granted""")
    A.x("COMMIT")
    t.join(timeout=30)
    if isinstance(res.get("r"), Exception):
        B.x("ROLLBACK")
    else:
        B.x("COMMIT")
    fin = O.x(SEL)[0]
    items = heap_items(O, "inmet3", 0)
    # a versão visível é o line pointer do ctid devolvido pelo SELECT: (0,N) → lp N
    # (não dá para buscar pelo t_ctid: a versão anterior também aponta para (0,N))
    live_lp = int(str(fin[0]).strip("()").split(",")[1])
    live = [r for r in items if r[0] == live_lp][0]
    err = res.get("r")
    record("D3", **{f"writers_{level.replace(' ', '_').lower()}": {
        "b_observed_blocked": blocked, "wait_event": act[0][3] if act else None,
        "blocked_by_count": len(act[0][4]) if act else 0,
        "ungranted_lock": lk[0][0] if lk else None,
        "b_error_sqlstate": getattr(getattr(err, "diag", None), "sqlstate", None),
        "final_temp": fin[3],
        "final_xmax_lock_only": bool((live[7] or 0) & INFO_LOCK_ONLY),
        "final_xmin_equals_xmax": int(live[4]) == int(live[5])}})


two_writers("READ COMMITTED")
note("""READ COMMITTED: B esperou o lock da linha (wait_event = transactionid de A). Quando A comitou,
B releu a versão MAIS NOVA (EvalPlanQual) e aplicou +0.5 sobre ela: 27.9 → 28.4 → 28.9.
Nenhum update se perdeu porque o cálculo (temp + 0.5) foi feito dentro do UPDATE.
No raio-X, a versão final tem xmax = o próprio XID de B com XMAX_LOCK_ONLY: é o lock de linha
que B tomou ao reavaliar, herdado pela versão nova — não é uma exclusão.""")
two_writers("REPEATABLE READ")
note("""REPEATABLE READ: B também esperou, mas ao ver que a linha mudou depois do seu snapshot
recebeu 40001 (serialization_failure). A aplicação deve repetir a transação. Final = 28.4.""")

# ---------------------------------------------------------------- parte 5
step("Parte 5 — lost update de aplicação (ler, calcular no cliente, gravar) em READ COMMITTED")
setup()
A.x("BEGIN")
ta = A.x("SELECT temp FROM inmet3 WHERE " + KEY)[0][0]
B.x("BEGIN")
tb = B.x("SELECT temp FROM inmet3 WHERE " + KEY)[0][0]
A.x(f"UPDATE inmet3 SET temp = {round(ta + 0.5, 1)} WHERE {KEY}")
A.x("COMMIT")
B.x(f"UPDATE inmet3 SET temp = {round(tb + 0.5, 1)} WHERE {KEY}")
B.x("COMMIT")
record("D3", lost_update_final_temp=O.x(SEL)[0][3])
note("Duas correções de +0.5, resultado 28.4: a de A foi sobrescrita. MVCC não impede isso sozinho.")
setup()
out("Correção: SELECT ... FOR UPDATE serializa os dois leitores-escritores")
A.x("BEGIN")
ta = A.x(f"SELECT temp FROM inmet3 WHERE {KEY} FOR UPDATE")[0][0]
B.x("BEGIN")
res: dict = {}
bpid = B.one("SELECT pg_backend_pid()")
t = threading.Thread(target=lambda: res.update(r=B.x(f"SELECT temp FROM inmet3 WHERE {KEY} FOR UPDATE")))
t.start()
fu_blocked = wait_until(lambda: O.one(f"SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = {bpid}"))
out("[obs] B bloqueado no FOR UPDATE até A terminar")
A.x(f"UPDATE inmet3 SET temp = {round(ta + 0.5, 1)} WHERE {KEY}")
A.x("COMMIT")
t.join(timeout=30)
tb = res["r"][0][0]
B.x(f"UPDATE inmet3 SET temp = {round(tb + 0.5, 1)} WHERE {KEY}")
B.x("COMMIT")
record("D3", for_update_b_observed_blocked=fu_blocked, for_update_b_read_temp=tb,
       for_update_final_temp=O.x(SEL)[0][3])

step("Resumo D3")
note("""Leitor × escritor: nunca se bloqueiam (B leu 27.9 enquanto A segurava a linha).
Versão antiga: no PRÓPRIO heap, mesma página quando há espaço (HOT), ligada por t_ctid.
Escritor × escritor: lock de linha (via XID). RC reavalia e segue; RR aborta com 40001.
ROLLBACK não desfaz páginas: deixa tuplas mortas para o VACUUM (D4).""")
for sess in (A, B, C, O):
    sess.close()
