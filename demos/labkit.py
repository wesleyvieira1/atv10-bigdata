"""Utilitários comuns às demonstrações D1–D6.

Objetivo: cada demo imprime um "roteiro" legível, parecido com uma sessão
psql, em que fica claro QUEM executou o quê (sessão A, B, observador) e
qual foi a saída REAL do servidor. Nada aqui inventa resultados.
"""
from __future__ import annotations

import json
import os
import struct
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import psycopg

DSN = os.environ.get("PGDSN", "host=localhost port=55432 dbname=lab user=lab password=lab")
STATE_DIR = Path("/work/outputs/_state")

_print_lock = threading.Lock()


# --------------------------------------------------------------------------- saída
def out(text: str = "") -> None:
    with _print_lock:
        print(text, flush=True)


def banner(title: str) -> None:
    out()
    out("=" * 78)
    out(title)
    out("=" * 78)


def step(title: str) -> None:
    out()
    out(f"--- {title} " + "-" * max(0, 73 - len(title)))


def note(text: str) -> None:
    for line in text.strip().splitlines():
        out(f"  # {line}")


def _fmt(v) -> str:
    if v is None:
        return ""
    if isinstance(v, (bytes, bytearray, memoryview)):
        b = bytes(v)
        h = b.hex()
        return "\\x" + (h if len(h) <= 64 else h[:64] + f"…({len(b)} B)")
    if isinstance(v, float):
        return f"{v:.6g}"
    if isinstance(v, Decimal):
        return str(v)
    if isinstance(v, (list, tuple)):
        return "{" + ",".join(_fmt(x) for x in v) + "}"
    return str(v)


def table(cols, rows, max_width: int = 60) -> None:
    """Imprime no formato alinhado do psql."""
    srows = [[_fmt(v) for v in r] for r in rows]
    srows = [[c if len(c) <= max_width else c[: max_width - 1] + "…" for c in r] for r in srows]
    widths = [len(c) for c in cols]
    for r in srows:
        for i, c in enumerate(r):
            widths[i] = max(widths[i], len(c))
    lines = [" " + " | ".join(c.ljust(widths[i]) for i, c in enumerate(cols))]
    lines.append("-" + "-+-".join("-" * w for w in widths) + "-")
    for r in srows:
        lines.append(" " + " | ".join(c.ljust(widths[i]) for i, c in enumerate(r)))
    lines.append(f"({len(srows)} {'linha' if len(srows) == 1 else 'linhas'})")
    with _print_lock:
        print("\n".join(lines), flush=True)


# --------------------------------------------------------------------------- sessões
class Session:
    """Uma conexão nomeada. Cada SQL é ecoado como `[A] sql` antes da saída."""

    def __init__(self, name: str, autocommit: bool = True, echo: bool = True):
        self.name = name
        self.echo = echo
        self.conn = psycopg.connect(DSN, autocommit=autocommit, application_name=f"lab-{name}")
        self.notices: list[str] = []   # mensagens INFO/NOTICE do servidor (p.ex. VACUUM VERBOSE)
        self.conn.add_notice_handler(self._notice)

    def _notice(self, diag) -> None:
        msg = diag.message_primary or ""
        det = diag.message_detail
        sev = diag.severity or "NOTICE"
        self.notices.append(msg + ("\n" + det if det else ""))
        for line in (f"{sev}:  {msg}" + (f"\n{det}" if det else "")).splitlines():
            out(f"  [{self.name}] {line}")

    def _echo(self, sql: str) -> None:
        if not self.echo:
            return
        lines = [l for l in sql.strip().splitlines()]
        prefix = f"[{self.name}]=> "
        out(prefix + lines[0])
        for l in lines[1:]:
            out(" " * len(prefix) + l)

    def x(self, sql: str, params=None, show: bool = True, quiet: bool = False):
        """Executa e (opcionalmente) imprime o resultado. Retorna as linhas."""
        if not quiet:
            self._echo(sql)
        cur = self.conn.execute(sql, params)
        if cur.description is None:
            if show and not quiet:
                out(cur.statusmessage or "")
            return []
        rows = cur.fetchall()
        if show and not quiet:
            table([d.name for d in cur.description], rows)
        return rows

    def one(self, sql: str, params=None):
        """Valor escalar, sem eco (usado para medir)."""
        return self.conn.execute(sql, params).fetchone()[0]

    def try_x(self, sql: str, params=None, show: bool = True):
        """Executa esperando que possa falhar; imprime o ERRO real do servidor."""
        self._echo(sql)
        try:
            cur = self.conn.execute(sql, params)
            if cur.description:
                rows = cur.fetchall()
                if show:
                    table([d.name for d in cur.description], rows)
                return rows
            out(cur.statusmessage or "")
            return None
        except psycopg.Error as e:
            diag = e.diag
            out(f"  [{self.name}] ERROR:  {diag.message_primary}  (SQLSTATE {diag.sqlstate})")
            if diag.message_detail:
                out(f"  [{self.name}] DETAIL:  {diag.message_detail}")
            return e

    def close(self) -> None:
        self.conn.close()


def wait_until(pred, timeout: float = 20.0, interval: float = 0.05) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(interval)
    return False


# --------------------------------------------------------------------------- decodificação
PG_EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)


def decode_timestamptz(b: bytes) -> str:
    us = struct.unpack("<q", b)[0]
    return f"int64 LE = {us} µs desde 2000-01-01 UTC → {PG_EPOCH + timedelta(microseconds=us)}"


def decode_float4(b: bytes) -> str:
    return f"float4 LE = {struct.unpack('<f', b)[0]!r}"


def decode_int2(b: bytes) -> str:
    return f"int2 LE = {struct.unpack('<h', b)[0]}"


def decode_short_varlena(b: bytes) -> str:
    hdr = b[0]
    if hdr & 0x01:  # varlena de 1 byte de cabeçalho (little-endian: bit 0 = 1)
        length = hdr >> 1
        return f"varlena curta: cabeçalho 0x{hdr:02x} → {length} B no total → texto {b[1:length]!r}"
    return f"varlena 4B: {b[:16].hex()}…"


# t_infomask / t_infomask2 (src/include/access/htup_details.h)
INFOMASK = {
    0x0001: "HASNULL", 0x0002: "HASVARWIDTH", 0x0004: "HASEXTERNAL",
    0x0100: "XMIN_COMMITTED", 0x0200: "XMIN_INVALID",
    0x0400: "XMAX_COMMITTED", 0x0800: "XMAX_INVALID",
    0x1000: "XMAX_IS_MULTI", 0x2000: "UPDATED", 0x0080: "XMAX_LOCK_ONLY",
}
INFOMASK2 = {0x4000: "HOT_UPDATED", 0x8000: "HEAP_ONLY"}


def infomask_flags(m: int | None, m2: int | None) -> str:
    if m is None:
        return ""
    f = [n for b, n in INFOMASK.items() if m & b]
    if (m & 0x0300) == 0x0300:
        f = [x for x in f if x not in ("XMIN_COMMITTED", "XMIN_INVALID")] + ["XMIN_FROZEN"]
    f += [n for b, n in INFOMASK2.items() if (m2 or 0) & b]
    return ",".join(f)


LP_FLAGS = {0: "UNUSED", 1: "NORMAL", 2: "REDIRECT", 3: "DEAD"}


def heap_items(s: Session, rel: str, page: int, show=True, where: str = ""):
    """heap_page_items com flags decodificadas (o 'raio-X' da Figura 2)."""
    rows = s.x(
        f"""SELECT lp, lp_off, lp_flags, lp_len, t_xmin, t_xmax, t_ctid,
                   t_infomask, t_infomask2
              FROM heap_page_items(get_raw_page('{rel}', {page})) {where}""",
        quiet=True,
    )
    pretty = [
        (lp, LP_FLAGS.get(fl, fl), off, ln, xmin, xmax, ctid, infomask_flags(m, m2))
        for (lp, off, fl, ln, xmin, xmax, ctid, m, m2) in rows
    ]
    if show:
        out(f"[raio-X] heap_page_items(get_raw_page('{rel}', {page}))")
        table(["lp", "lp_flags", "lp_off", "lp_len", "xmin", "xmax", "t_ctid", "flags"], pretty, max_width=80)
    return rows


# --------------------------------------------------------------------------- métricas (evidência em JSON)
METRICS_DIR = Path("/work/outputs/metrics")


def reset_metrics(demo: str) -> None:
    """Começa um arquivo de métricas limpo para a demo (chamado no início de cada uma)."""
    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    (METRICS_DIR / f"{demo}.json").write_text("{}")


def record(demo: str, **values) -> None:
    """Grava fatos medidos em outputs/metrics/<demo>.json: o texto é para humanos,
    o JSON para verificação automática e comparação entre execuções."""
    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    path = METRICS_DIR / f"{demo}.json"
    data = json.loads(path.read_text()) if path.exists() else {}
    data.update(values)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False, default=str))


# --------------------------------------------------------------------------- estado entre fases
def save_state(name: str, data: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    (STATE_DIR / f"{name}.json").write_text(json.dumps(data, indent=2, default=str))


def load_state(name: str) -> dict:
    return json.loads((STATE_DIR / f"{name}.json").read_text())


def pretty_bytes(n: float) -> str:
    for unit in ("B", "kB", "MB", "GB"):
        if abs(n) < 1024 or unit == "GB":
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.2f} {unit}"
        n /= 1024
    return str(n)


if __name__ == "__main__":
    sys.exit("módulo de apoio; rode as demos dNN_*.py")
