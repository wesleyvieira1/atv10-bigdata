# Seu data engine por dentro — PostgreSQL 18

Exercício da seção 12 da aula *Anatomia de Data Engines* (GDCOC0098 · Big Data, UFPB).
Engine: **PostgreSQL 18.7** (imagem `pgvector/pgvector:pg18`).

Cada demonstração D1–D6 roda do zero e imprime **saídas reais** do servidor. As saídas
da última execução estão em [`outputs/`](outputs/), e o relatório que liga cada evidência
aos conceitos da aula está em [`relatorio.md`](relatorio.md).

## Como reproduzir

Requisitos: Docker com Compose v2 e bash (Linux, macOS, WSL ou Git Bash no Windows).

```bash
./run.sh            # recria o cluster (down -v), roda D1..D6 e grava outputs/*.txt
./run.sh d3 d5      # roda só algumas demos (com o cluster já de pé)
docker compose down -v   # limpa tudo
```

Uma execução completa leva cerca de 1–2 minutos (sem contar o download das imagens).

## O que cada demo mostra

| Demo | Pergunta da aula | Arquivo | Ferramentas usadas |
|---|---|---|---|
| D1 Estrutura física | Como (A320, 10h, 27.9) fica armazenada? | `demos/d1_estrutura_fisica.py` | `pageinspect` (page_header, heap_page_items, tuple_data_split, bt_page_items), `pg_read_binary_file` no arquivo da relação, TOAST |
| D2 Escrita e durabilidade | Qual log protege a escrita? `kill -9` e recuperação | `demos/d2_durabilidade.py` + `run.sh` | `pg_walinspect`, `pg_waldump`, `pg_ls_waldir`, `pg_stat_wal`, `pg_buffercache`, `docker kill -s SIGKILL`, log do recovery, `pg_xact_status` |
| D3 Concorrência e versões | Sessões A e B (27.9 → 28.4), versão antiga, dois escritores | `demos/d3_concorrencia.py` | `pg_current_snapshot`, `ctid/xmin/xmax`, `heap_page_items`, `pg_locks`, `pg_blocking_pids` |
| D4 Limpeza | Quem remove o que ficou velho? Antes/depois com números | `demos/d4_limpeza.py` | `pgstattuple`, `pgstatindex`, `VACUUM (VERBOSE)`, `VACUUM FULL`, `age(relfrozenxid)`, `VACUUM FREEZE` |
| D5 Posição RUM | Medir U, M e R e posicionar o engine | `demos/d5_rum.py` | `EXPLAIN (ANALYZE, BUFFERS, WAL)`, `/proc/<pid>/io`, `pg_relation_size`, B-tree × BRIN |
| D6 Uma extensão | Onde o índice mora? É atualizado junto com o dado? | `demos/d6_extensao_fts_vetor.py` | `tsvector` + GIN (`gin_metapage_info`, pending list), teste grava-e-busca; anexo com pgvector/HNSW |

## Estrutura

```
docker-compose.yml       pg (motor) + lab (cliente Python que abre as sessões A, B, observador)
run.sh                   orquestra as demos; D2 usa o host para o kill -9
sql/init/                extensões criadas no initdb
lab/Dockerfile           python:3.13-slim + psycopg 3
demos/labkit.py          utilitários: sessões nomeadas, impressão estilo psql, decodificação de flags
demos/d1..d6_*.py        as demonstrações
outputs/                 saídas reais da última execução (D1.txt … D6.txt)
relatorio.md             relatório (evidência → conceito)
outputs/metrics/         fatos medidos por demo, em JSON (evidência legível por máquina)
```

## Decisões de projeto

- **Saídas determinísticas.** `checkpoint_timeout=1h` e `autovacuum_enabled=off` nas tabelas
  de demonstração: checkpoints e vacuums só acontecem quando a demo os pede, então os
  "antes/depois" são nossos, não do autovacuum.
- **Várias sessões de verdade.** D3 usa conexões independentes e threads para mostrar um
  escritor bloqueado (`wait_event = transactionid`) enquanto o observador consulta `pg_locks`.
- **Planos isolados sem truques.** Em D5, cada consulta roda numa transação que faz
  `DROP INDEX` dos outros índices e termina em `ROLLBACK` (DDL transacional do próprio PostgreSQL).
- **Dados sintéticos.** As leituras imitam a estação A320 (João Pessoa) e mais 99 estações,
  mas são geradas por `generate_series`, não vêm do INMET.
- **kill -9 ≠ queda de energia.** O SIGKILL derruba o postmaster, mas não o cache de páginas
  do SO. Para testar `fsync` de verdade seria preciso derrubar a VM. Isso está registrado no D2.
