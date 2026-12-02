"""D1 — Estrutura física.

Pergunta: como a leitura (A320, 10h, temp = 27.9) fica armazenada?
Evidências: arquivo da relação no disco, cabeçalho da página, line pointers,
cabeçalho da tupla (xmin/xmax/ctid), bytes de cada coluna decodificados,
os MESMOS bytes lidos direto do arquivo, a entrada do B-tree e o TOAST.
"""
import struct

from labkit import (Session, banner, step, note, out, table, heap_items, reset_metrics, record,
                    decode_short_varlena, decode_timestamptz, decode_float4, decode_int2)

banner("D1 — Estrutura física: onde mora (A320, 10h, 27.9)?")
reset_metrics("D1")
s = Session("A")

step("1. Esquema: heap + B-tree (estacao, ts)")
s.x("DROP TABLE IF EXISTS inmet CASCADE")
s.x("""CREATE TABLE inmet (
    estacao text        NOT NULL,
    ts      timestamptz NOT NULL,
    temp    real,
    umid    smallint,
    obs     text
) WITH (autovacuum_enabled = off)""")
s.x("CREATE INDEX inmet_estacao_ts ON inmet (estacao, ts)")
s.x("""INSERT INTO inmet (estacao, ts, temp, umid)
VALUES ('A320', '2026-11-20 10:00:00+00', 27.9, 78)""")
s.x("SELECT ctid, xmin, xmax, * FROM inmet")
note("ctid = (página, line pointer). A linha está no line pointer 1 da página 0.")

step("2. O arquivo físico da tabela e do índice")
s.x("""SELECT c.relname, pg_relation_filepath(c.oid) AS arquivo,
       pg_relation_size(c.oid) AS bytes,
       pg_relation_size(c.oid) / current_setting('block_size')::int AS paginas
  FROM pg_class c WHERE c.relname IN ('inmet', 'inmet_estacao_ts')""")
s.x("CHECKPOINT")
s.x("""SELECT size, modification
  FROM pg_stat_file(pg_relation_filepath('inmet'))""")
note("Após o CHECKPOINT a página suja saiu de shared_buffers para o arquivo: 8192 B = 1 página.")

step("3. Cabeçalho da página (PageHeaderData, 24 B)")
s.x("""SELECT lsn, flags, lower, upper, special, pagesize, version
  FROM page_header(get_raw_page('inmet', 0))""")
note("""lower = fim do vetor de line pointers (24 B de cabeçalho + 4 B por lp)
upper = início da área de tuplas, que cresce do FIM da página para trás
upper - lower = espaço livre no meio (Figura 2, itens 1 e 2)""")

step("4. Line pointer + cabeçalho da tupla (HeapTupleHeaderData)")
heap_items(s, "inmet", 0)
s.x("""SELECT lp, t_hoff, t_bits, t_infomask2 & 2047 AS natts, length(t_data) AS bytes_dados
  FROM heap_page_items(get_raw_page('inmet', 0))""")
note("""t_hoff = 24: cabeçalho de 23 B alinhado a 8 (xmin, xmax, cid, ctid, infomask...).
t_bits presente porque a coluna obs é NULL: o bitmap de nulos economiza o espaço do valor.""")

step("5. Os bytes de cada coluna, decodificados à mão")
rows = s.x("""SELECT tuple_data_split('inmet'::regclass, t_data, t_infomask, t_infomask2, t_bits)
  FROM heap_page_items(get_raw_page('inmet', 0)) WHERE lp = 1""", show=False, quiet=True)
cols = rows[0][0]
names = ["estacao (text)", "ts (timestamptz)", "temp (real)", "umid (smallint)", "obs (text)"]
dec = [decode_short_varlena, decode_timestamptz, decode_float4, decode_int2, None]
pretty = []
for n, b, f in zip(names, cols, dec):
    if b is None:
        pretty.append((n, "NULL", "bit 0 no t_bits; nenhum byte gravado"))
    else:
        b = bytes(b)
        pretty.append((n, "\\x" + b.hex(), f(b)))
table(["coluna", "bytes no heap", "interpretação"], pretty, max_width=90)
b_est, b_ts, b_temp, b_umid, b_obs = (None if c is None else bytes(c) for c in cols)
record("D1",
       estacao=b_est[1:(b_est[0] >> 1)].decode(),
       ts_us_since_2000=struct.unpack("<q", b_ts)[0],
       temp=struct.unpack("<f", b_temp)[0],
       umid=struct.unpack("<h", b_umid)[0],
       obs_is_null=b_obs is None)
raw = s.x("SELECT t_data FROM heap_page_items(get_raw_page('inmet', 0)) WHERE lp = 1", quiet=True)[0][0]
out(f"t_data completo ({len(bytes(raw))} B): \\x{bytes(raw).hex()}")
note("""Entre 'A320' (5 B) e o timestamptz há 3 B de padding: int8 exige alinhamento de 8.
Ordem das colunas importa para o espaço (conta M da seção 1.1).""")

step("6. Os mesmos bytes, lidos direto do arquivo no disco")
lp_off, lp_len = s.x("SELECT lp_off, lp_len FROM heap_page_items(get_raw_page('inmet',0)) WHERE lp=1",
                     quiet=True)[0]
eq = s.x(f"""SELECT pg_read_binary_file(pg_relation_filepath('inmet'), {lp_off}, {lp_len})
       = substr(get_raw_page('inmet', 0), {lp_off} + 1, {lp_len}) AS arquivo_igual_a_pagina,
       encode(pg_read_binary_file(pg_relation_filepath('inmet'), {lp_off} + 24, 5), 'escape') AS bytes_24_a_28""")
record("D1", lp_off=lp_off, lp_len=lp_len, file_equals_page=eq[0][0], file_bytes_text=eq[0][1])
note(f"A tupla começa no byte {lp_off} do arquivo (perto do fim dos 8192 B): as tuplas crescem de trás para a frente.")

step("7. O índice B-tree guarda (chave → TID), sem xmin/xmax")
s.x("SELECT magic, version, root, level, fastroot FROM bt_metap('inmet_estacao_ts')")
bt = s.x("SELECT itemoffset, ctid, itemlen, data FROM bt_page_items('inmet_estacao_ts', 1)")
record("D1", index_ctids=[str(r[1]) for r in bt],
       heap_file=s.one("SELECT pg_relation_filepath('inmet')"),
       index_file=s.one("SELECT pg_relation_filepath('inmet_estacao_ts')"))
note("""A entrada do índice aponta para ctid (0,1). Não há informação de visibilidade:
quem chega pelo índice precisa visitar o heap (ou a visibility map) para saber se a linha vale.""")

step("8. TOAST: valores grandes saem da página")
s.x("""SELECT c.relname, t.relname AS tabela_toast
  FROM pg_class c JOIN pg_class t ON t.oid = c.reltoastrelid WHERE c.relname = 'inmet'""")
s.x("""INSERT INTO inmet (estacao, ts, temp, umid, obs) VALUES
  ('A320', '2026-11-20 11:00:00+00', 28.6, 74, repeat('chuva fraca; ', 400)),          -- compressível
  ('A320', '2026-11-20 12:00:00+00', 29.3, 70,
     (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, 200)))         -- incompressível""")
tr = s.x("""SELECT ts, octet_length(obs) AS bytes_logicos, pg_column_size(obs) AS bytes_gravados,
       pg_column_compression(obs) AS compressao,
       pg_column_toast_chunk_id(obs) AS toast_chunk_id,
       CASE WHEN pg_column_toast_chunk_id(obs) IS NOT NULL THEN 'fora da página (pg_toast)'
            ELSE 'dentro da página' END AS onde
  FROM inmet WHERE obs IS NOT NULL ORDER BY ts""")
toast = s.one("SELECT t.oid::regclass::text FROM pg_class c JOIN pg_class t ON t.oid=c.reltoastrelid WHERE c.relname='inmet'")
ch = s.x(f"SELECT chunk_id, count(*) AS chunks, sum(length(chunk_data)) AS bytes FROM {toast} GROUP BY chunk_id")
items = heap_items(s, "inmet", 0)
record("D1", toast_rows=[{"logical": r[1], "stored": r[2], "compression": r[3],
                          "external": r[4] is not None} for r in tr],
       toast_chunks=[{"chunks": r[1], "bytes": r[2]} for r in ch],
       external_tuple_has_flag=any(m & 0x0004 for (*_, m, _m2) in items if m is not None),
       external_tuple_lp_len=items[2][3])
note("""Texto repetitivo (5200 B) foi comprimido inline (pglz) e cabe na página.
Texto aleatório (6400 B) não comprime: vai para a tabela pg_toast em chunks de ~2 KB
e a tupla no heap guarda só um ponteiro de 18 B (lp_len pequeno acima).""")

step("Resumo D1")
note("""A leitura é uma tupla de ~46 B num arquivo de páginas de 8 KB sem ordem por chave (heap).
Endereço físico = TID (página, lp). O índice B-tree é OUTRO arquivo, ordenado, com chave→TID.
Overhead por linha: 4 B de line pointer + 24 B de cabeçalho para 19 B úteis (22 B com padding).
Tupla de 46 B + lp de 4 B = 50 B no disco para 19 B lógicos: M ≈ 2,6× antes de qualquer índice.""")
s.close()
