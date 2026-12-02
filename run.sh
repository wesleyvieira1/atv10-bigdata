#!/usr/bin/env bash
# Executa o laboratório do zero e grava as saídas reais em outputs/.
#
#   ./run.sh            # tudo: recria o cluster e roda D1..D6
#   ./run.sh d3 d5      # só as demos pedidas (cluster já de pé)
#
# Requer: Docker + Docker Compose v2, bash (Linux/macOS/WSL/Git Bash).
set -euo pipefail
cd "$(dirname "$0")"

# Git Bash no Windows converte "/var/lib/..." em caminhos do Windows: desliga isso.
export MSYS_NO_PATHCONV=1 MSYS2_ARG_CONV_EXCL="*"

OUT=outputs
mkdir -p "$OUT"

log() { printf '\n\033[1;34m>>> %s\033[0m\n' "$*"; }

wait_healthy() {
  for _ in $(seq 1 90); do
    if docker compose exec -T pg pg_isready -U lab -d lab >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "PostgreSQL não ficou pronto" >&2; return 1
}

lab() { docker compose --progress quiet run --rm -T lab python "demos/$1" "${@:2}"; }

psql_pg() { docker compose exec -T pg psql -U lab -d lab -X -v ON_ERROR_STOP=1 "$@"; }

run_demo() {   # run_demo d1 arquivo.py
  local id=$1 file=$2
  log "$id → $OUT/$id.txt"
  lab "$file" 2>&1 | tee "$OUT/$id.txt"
}

d1() { run_demo D1 d1_estrutura_fisica.py; }
d3() { run_demo D3 d3_concorrencia.py; }
d4() { run_demo D4 d4_limpeza.py; }
d5() { run_demo D5 d5_rum.py; }
d6() { run_demo D6 d6_extensao_fts_vetor.py; }

# D2 precisa do host: derrubar o processo com SIGKILL e religar.
d2() {
  log "D2 → $OUT/D2.txt"
  {
    lab d2_durabilidade.py prepare

    # shellcheck disable=SC1091
    source "$OUT/_state/d2_lsn.env"
    echo
    echo "--- pg_waldump: os registros do INSERT único, direto dos segmentos em pg_wal ----"
    echo "[host]\$ pg_waldump -p \$PGDATA/pg_wal -s $LSN_BEFORE -e $LSN_AFTER"
    docker compose exec -T pg bash -c "pg_waldump -p \"\$PGDATA/pg_wal\" -s $LSN_BEFORE -e $LSN_AFTER" || true

    echo
    echo "--- Transação em voo: BEGIN; INSERT 5000 linhas; (sem COMMIT) -----------------"
    docker compose exec -T -d pg psql -U lab -d lab -X -c \
      "BEGIN; INSERT INTO d2_wal (estacao, ts, temp, lote) SELECT 'A320', now(), 99.9, 'EM-VOO' FROM generate_series(1,5000); SELECT pg_sleep(3600);"
    lab d2_durabilidade.py inflight

    echo
    echo "--- kill -9 no postmaster (PID 1 do contêiner) ---------------------------------"
    echo "[host]\$ docker kill --signal=SIGKILL pg-engine-lab-pg"
    T0=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    docker kill --signal=SIGKILL pg-engine-lab-pg >/dev/null
    sleep 1
    docker inspect -f 'estado do contêiner: {{.State.Status}}  exit code: {{.State.ExitCode}}' pg-engine-lab-pg

    echo
    echo "--- Religando: o startup process faz crash recovery a partir do último checkpoint"
    docker compose --progress quiet start pg
    wait_healthy
    docker compose logs --no-log-prefix --since "$T0" pg 2>&1 \
      | grep -E "not properly shut down|automatic recovery|redo starts|redo done|ready to accept|checkpoint complete|database system was" || true

    lab d2_durabilidade.py verify
  } 2>&1 | tee "$OUT/D2.txt"
}

if [[ $# -eq 0 ]]; then
  log "Recriando o laboratório do zero (docker compose down -v)"
  docker compose down -v --remove-orphans >/dev/null 2>&1 || true
  docker compose build -q lab
  docker compose up -d pg
  wait_healthy
  psql_pg -c "SELECT version();" | tee "$OUT/00_versao.txt"
  set -- d1 d2 d3 d4 d5 d6
fi

for d in "$@"; do "$d"; done
log "Pronto. Saídas reais em $OUT/"
