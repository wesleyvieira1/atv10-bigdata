"""D2 — Escrita e durabilidade (WAL).

Fases (orquestradas por run.sh, porque o kill -9 acontece no host):
  prepare  : mostra o WAL de UM insert (com e sem full-page image), depois o
             WAL crescendo com 200 mil linhas comitadas.
  inflight : confirma que há uma transação NÃO comitada em andamento e anota
             o XID dela; run.sh então mata o postmaster com SIGKILL.
  verify   : depois do crash recovery, confere que tudo o que foi comitado
             está lá e que a transação em voo sumiu, embora seus bytes
             estejam fisicamente no heap (o "rollback" é só o pg_xact).
"""
import sys

from labkit import (Session, banner, step, note, out, table, save_state, load_state,
                    pretty_bytes, wait_until, STATE_DIR, reset_metrics, record)

phase = sys.argv[1] if len(sys.argv) > 1 else "prepare"
s = Session("A")


def wal_files():
    return s.x("""SELECT count(*) AS segmentos, pg_size_pretty(sum(size)) AS tamanho,
       max(name) AS ultimo_segmento FROM pg_ls_waldir()""")


if phase == "prepare":
    banner("D2 — Escrita e durabilidade: qual log protege a escrita?")
    reset_metrics("D2")
    step("1. Configuração relevante")
    s.x("""SELECT name, setting FROM pg_settings
 WHERE name IN ('wal_level','fsync','synchronous_commit','full_page_writes',
                'wal_segment_size','checkpoint_timeout','data_checksums')
 ORDER BY name""")

    s.x("DROP TABLE IF EXISTS d2_wal")
    s.x("""CREATE TABLE d2_wal (id bigserial PRIMARY KEY, estacao text, ts timestamptz,
                      temp real, lote text) WITH (autovacuum_enabled = off)""")

    s.x("INSERT INTO d2_wal (estacao, ts, temp, lote) VALUES ('A320', '2026-11-20 09:00+00', 27.1, 'semente')")
    s.x("SELECT count(*) FROM d2_wal", quiet=True)  # aquece catálogo/hint bits antes do checkpoint
    s.x("VACUUM pg_class, pg_attribute, pg_type, pg_depend", quiet=True)

    step("2. Um INSERT logo após um CHECKPOINT: o WAL leva a página inteira (FPI)")
    s.x("CHECKPOINT")
    lsn0 = s.one("SELECT pg_current_wal_insert_lsn()")
    s.x("INSERT INTO d2_wal (estacao, ts, temp, lote) VALUES ('A320', '2026-11-20 10:00+00', 27.9, 'base')")
    lsn1 = s.one("SELECT pg_current_wal_insert_lsn()")
    out(f"LSN antes = {lsn0}   LSN depois = {lsn1}")
    r1 = s.x(f"""SELECT start_lsn, resource_manager AS rmgr, record_type, record_length AS len,
       fpi_length AS fpi, left(block_ref, 70) AS block_ref
  FROM pg_get_wal_records_info('{lsn0}', '{lsn1}')""")
    wal1 = s.x(f"SELECT pg_wal_lsn_diff('{lsn1}', '{lsn0}') AS bytes_de_wal_para_1_linha")[0][0]
    note("""Heap/INSERT (a tupla), Btree/INSERT_LEAF (a chave primária) e Transaction/COMMIT.
Como foi a 1ª mudança dessas páginas após o checkpoint, os registros de Heap e Btree levam
a página inteira (coluna fpi > 0, '(FPW)' no block_ref) — full_page_writes protege contra
'torn page' (o disco gravar só metade dos 8 KB numa queda de energia).""")

    step("3. O MESMO INSERT de novo, sem checkpoint no meio: só o delta vai ao WAL")
    lsn2 = s.one("SELECT pg_current_wal_insert_lsn()")
    s.x("INSERT INTO d2_wal (estacao, ts, temp, lote) VALUES ('A320', '2026-11-20 11:00+00', 28.6, 'base')")
    lsn3 = s.one("SELECT pg_current_wal_insert_lsn()")
    r2 = s.x(f"""SELECT start_lsn, resource_manager AS rmgr, record_type, record_length AS len,
       fpi_length AS fpi FROM pg_get_wal_records_info('{lsn2}', '{lsn3}')""")
    wal2 = s.x(f"SELECT pg_wal_lsn_diff('{lsn3}', '{lsn2}') AS bytes_de_wal_para_1_linha")[0][0]
    record("D2",
           wal_bytes_insert_after_checkpoint=int(wal1), wal_bytes_insert_steady=int(wal2),
           records_after_checkpoint=[f"{r[1]}/{r[2]}" for r in r1],
           fpi_after_checkpoint={f"{r[1]}/{r[2]}": r[4] for r in r1 if r[1] in ("Heap", "Btree")},
           records_steady=[f"{r[1]}/{r[2]}" for r in r2],
           fpi_steady_total=sum(r[4] for r in r2))

    (STATE_DIR).mkdir(parents=True, exist_ok=True)
    (STATE_DIR / "d2_lsn.env").write_text(f"LSN_BEFORE={lsn0}\nLSN_AFTER={lsn1}\n")

    step("4. O log crescendo: 200 mil leituras comitadas em 20 transações")
    seg0 = wal_files()[0][0]
    w0 = s.one("SELECT pg_current_wal_insert_lsn()")
    s.x("SELECT pg_stat_reset_shared('wal')")
    for i in range(20):
        s.x(f"""INSERT INTO d2_wal (estacao, ts, temp, lote)
SELECT 'A' || (300 + g % 100), '2026-01-01'::timestamptz + g * interval '1 min', 20 + random()*15, 'lote-{i:02d}'
  FROM generate_series(1, 10000) g""", quiet=i > 0)
    out("   ... (mais 19 lotes iguais)")
    w1 = s.one("SELECT pg_current_wal_insert_lsn()")
    out(f"WAL gerado: {pretty_bytes(float(s.one(f'''SELECT pg_wal_lsn_diff('{w1}', '{w0}')''')))}"
        f"  (LSN {w0} → {w1})")
    s.x("SELECT pg_stat_force_next_flush()", quiet=True)
    s.x("SELECT wal_records, wal_fpi, pg_size_pretty(wal_bytes) AS wal_bytes FROM pg_stat_wal")
    seg1 = wal_files()[0][0]
    s.x("""SELECT pg_size_pretty(pg_relation_size('d2_wal')) AS heap,
       pg_size_pretty(pg_indexes_size('d2_wal')) AS indices""")
    note("""Os dados ainda estão (em boa parte) só em shared_buffers: as páginas sujas só vão para
os arquivos da tabela no próximo checkpoint (checkpoint_timeout = 1h neste laboratório).
O que já está garantido em disco é o WAL: cada COMMIT fez fsync do log.""")
    dirty = s.x("""SELECT count(*) FILTER (WHERE isdirty) AS paginas_sujas_d2_wal, count(*) AS paginas_em_cache
  FROM pg_buffercache WHERE relfilenode = pg_relation_filenode('d2_wal')""")

    committed = s.one("SELECT count(*) FROM d2_wal")
    sumtemp = s.one("SELECT round(sum(temp)::numeric, 1) FROM d2_wal")
    record("D2", wal_segments_before=seg0, wal_segments_after=seg1,
           wal_bytes_bulk=int(s.one(f"SELECT pg_wal_lsn_diff('{w1}', '{w0}')")),
           dirty_pages_before_crash=dirty[0][0],
           committed_before=committed, sumtemp_before=str(sumtemp))
    save_state("d2", {"committed": committed, "sumtemp": str(sumtemp), "lsn_end": w1})
    out(f"\nEstado comitado antes do crash: {committed} linhas, soma(temp) = {sumtemp}")

elif phase == "inflight":
    step("5. Existe uma transação em voo (não comitada) segurando 5000 linhas")
    ok = wait_until(lambda: s.one("""SELECT count(*) FROM pg_stat_activity
         WHERE query LIKE 'BEGIN; INSERT INTO d2_wal%' AND wait_event = 'PgSleep'""") == 1, timeout=30)
    if not ok:
        sys.exit("transação em voo não apareceu")
    rows = s.x("""SELECT pid, backend_xid AS xid, state, wait_event, now() - xact_start AS aberta_ha
  FROM pg_stat_activity WHERE query LIKE 'BEGIN; INSERT INTO d2_wal%'""")
    xid = rows[0][1]
    # cluster recém-criado: epoch = 0, então o xid de 32 bits vale como xid8
    st_before = s.x(f"SELECT pg_xact_status('{xid}'::xid8) AS status_antes_do_crash")[0][0]
    vis = s.x("SELECT count(*) AS linhas_visiveis FROM d2_wal")[0][0]
    record("D2", inflight_xid=int(xid), inflight_status_before=st_before,
           visible_rows_during_inflight=vis)
    note("As 5000 linhas existem fisicamente no heap, mas ninguém as vê: xmin não comitou.")
    st = load_state("d2")
    st["inflight_xid"] = str(xid)
    save_state("d2", st)

elif phase == "verify":
    banner("D2 (cont.) — Depois do kill -9 e do crash recovery")
    st = load_state("d2")
    step("6. Tudo o que foi comitado sobreviveu?")
    s.x("SELECT pg_postmaster_start_time() AS postmaster_religado_em, pg_is_in_recovery()")
    rows = s.x("""SELECT count(*) AS linhas, round(sum(temp)::numeric, 1) AS soma_temp,
       count(*) FILTER (WHERE lote = 'EM-VOO') AS linhas_da_txn_em_voo
  FROM d2_wal""")
    n, soma, voo = rows[0]
    table(["verificação", "antes do crash", "depois do recovery", "ok?"], [
        ("linhas comitadas", st["committed"], n, "sim" if n == st["committed"] else "NÃO"),
        ("soma(temp)", st["sumtemp"], soma, "sim" if str(soma) == st["sumtemp"] else "NÃO"),
        ("linhas da txn em voo visíveis", 0, voo, "sim" if voo == 0 else "NÃO"),
    ])

    step("7. E a transação em voo? Os bytes estão no heap; o pg_xact diz 'aborted'")
    xid = st["inflight_xid"]
    st_after = s.x(f"SELECT {xid} AS xid, pg_xact_status('{xid}'::xid8) AS status_depois_do_recovery")[0][1]
    s.x(f"""SELECT count(*) AS tuplas_fisicas_da_txn_em_voo_no_heap
  FROM generate_series(0, pg_relation_size('d2_wal') / 8192 - 1) AS p,
       LATERAL heap_page_items(get_raw_page('d2_wal', p::int)) h
 WHERE h.t_xmin = {xid}""")
    phys = s.one(f"""SELECT count(*) FROM generate_series(0, pg_relation_size('d2_wal')/8192 - 1) p,
        LATERAL heap_page_items(get_raw_page('d2_wal', p::int)) h WHERE h.t_xmin = {xid}""")
    record("D2", committed_after=n, sumtemp_after=str(soma), inflight_visible_after=voo,
           inflight_status_after=st_after, inflight_physical_tuples_after=phys,
           in_recovery_after=s.one("SELECT pg_is_in_recovery()"))
    if phys < 5000:
        note(f"""Só {phys} das 5000 tuplas voltaram: o final da transação ainda estava nos WAL buffers.
Sem COMMIT, nada obriga o flush daquele trecho do log — e não importa, pois ela não comitou.""")
    note("""O WAL dessas tuplas foi gravado e reaplicado pelo redo. Não há undo: como não existe
registro de COMMIT para esse XID, o recovery o marca como abortado no pg_xact e as tuplas
viram lixo para o VACUUM. Rollback no PostgreSQL = um bit de status, não desfazer páginas.""")

    step("8. O que o recovery fez (pg_control)")
    s.x("""SELECT checkpoint_lsn, redo_lsn, timeline_id, checkpoint_time
  FROM pg_control_checkpoint()""")
    note("""Ponto de partida do redo = redo_lsn do último checkpoint. O log do servidor (acima) mostra
'redo starts at' e 'redo done at': tudo entre os dois foi reaplicado a partir do WAL.
Observação: kill -9 não perde o cache do SO; para simular queda de energia seria preciso
derrubar a VM. É por isso que fsync=on importa mesmo quando kill -9 'parece' inofensivo.""")
s.close()
