#!/usr/bin/env python3
"""envio-window-day.py — materialise ONE chain-day of evm_transfers from Envio HyperRPC.

Mirrors scripts/sqd-window-day.py: same WindowState cursor, same ndjson parts,
same write_unit publish-verify + clear. Source is EnvioSource.get_logs (ERC-20
Transfer topic, adaptive 50k-log split) for the chains SQD does not carry
(blast 81457, fantom 250, fraxtal 252, robinhood 4663) and as a second lane
anywhere else. Day -> block range by eth_getBlockByNumber binary search.
Logs carry no timestamp: block_timestamp is linearly interpolated between the
chunk's boundary block timestamps (seconds-level error, fine for a lake day).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

logger = logging.getLogger("envio-window-day")

from lite_indexer.archive import UnitSpec, write_unit  # noqa: E402
from lite_indexer.query.envio_source import TRANSFER_TOPIC, EnvioSource  # noqa: E402
from lite_indexer.query.sqd_daily import assemble_parts, clear_parts  # noqa: E402
from lite_indexer.query.sqd_day_state import DEFAULT_STATE_DIR, WindowState, save_state  # noqa: E402

STATE_DIR = DEFAULT_STATE_DIR / "envio"
BLOCK_BATCH = 2000


_RPC: dict[str, str] = {}
_TS_CACHE: dict[tuple[str, int], int] = {}


def _rpc_call(url: str, method: str, params: list, timeout: int = 10):
    import json as _json
    import urllib.request as _u

    body = _json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = _u.Request(url, data=body, headers={"Content-Type": "application/json"})
    with _u.urlopen(req, timeout=timeout) as r:
        d = _json.loads(r.read())
    if "error" in d:
        raise RuntimeError(str(d["error"])[:160])
    return d["result"]


def _rpc_url(chain: str) -> str:
    """First chain endpoint answering eth_blockNumber. NOT Envio: HyperRPC 429s deep blocks."""
    if chain in _RPC:
        return _RPC[chain]
    from lite_indexer.chains.endpoints import GET_LOGS_ENDPOINTS

    for u in GET_LOGS_ENDPOINTS.get(chain, []):
        try:
            _rpc_call(u, "eth_blockNumber", [])
            _RPC[chain] = u
            return u
        except (OSError, ValueError, RuntimeError) as exc:
            logger.warning("rpc endpoint %s failed: %s", u, exc)
            continue
    raise SystemExit(f"no RPC endpoint answers for {chain}")


def _rpc_ts(chain: str, block: int) -> int:
    key = (chain, block)
    if key in _TS_CACHE:
        return _TS_CACHE[key]
    r = _rpc_call(_rpc_url(chain), "eth_getBlockByNumber", [hex(block), False])
    t = int(str(r["timestamp"]), 16)
    _TS_CACHE[key] = t
    return t


def _first_at_or_after(chain: str, want: int, head: int) -> int | None:
    """Interpolated search for the first block with timestamp >= want (RPC, cached)."""
    t_hi = _rpc_ts(chain, head)
    if t_hi < want:
        return None
    lo, hi = 0, head
    t_lo = _rpc_ts(chain, 0)
    while hi - lo > 1:
        if t_hi > t_lo:
            guess = lo + int((hi - lo) * (want - t_lo) / (t_hi - t_lo))
        else:
            guess = (lo + hi) // 2
        guess = max(lo + 1, min(hi - 1, guess))
        tg = _rpc_ts(chain, guess)
        if tg >= want:
            hi, t_hi = guess, tg
        else:
            lo, t_lo = guess, tg
    return hi


def _open_day(src: EnvioSource, chain: str, day: dt.date) -> WindowState:
    path = STATE_DIR / f"{chain}__evm_transfers__{day.isoformat()}.json"
    if path.is_file():
        d = json.loads(path.read_text())
        return WindowState(**d)
    start = int(dt.datetime(day.year, day.month, day.day, tzinfo=dt.UTC).timestamp())
    end = start + 86400
    head = int(_rpc_call(_rpc_url(chain), "eth_blockNumber", []), 16)
    first = _first_at_or_after(chain, start, head)
    if first is None:
        raise SystemExit(f"no block at/after {day} on {chain}")
    after = _first_at_or_after(chain, end, head)
    last = (after - 1) if after is not None else head
    st = WindowState(chain=chain, table="evm_transfers", day=day.isoformat(), next_block=first, last_block=last)
    save_state(STATE_DIR, st)
    return st


def _row(src: EnvioSource, chain: str, log: dict, span: tuple[int, int, int, int]) -> dict:
    t_lo, t_hi, lo, hi = span
    r = src._map_transfer_log(chain, log)
    b = r["block_number"]
    t = t_lo + int((t_hi - t_lo) * ((b - lo) / max(1, hi - lo)))
    r["block_timestamp"] = dt.datetime.fromtimestamp(t, tz=dt.UTC)
    return r


def _write_chunk(src: EnvioSource, chain: str, lo: int, hi: int, fh) -> int:
    """Write one block-chunk's Transfer logs as ndjson rows; return the row count."""
    logs = src.get_logs(chain, lo, hi, topics=[TRANSFER_TOPIC])
    span = (_rpc_ts(chain, lo), _rpc_ts(chain, hi), lo, hi)
    for lg in logs:
        fh.write(json.dumps(_row(src, chain, lg, span), default=str) + "\n")
    return len(logs)


def _sit(src: EnvioSource, st: WindowState, rows_per_sitting: int, part_dir: Path) -> WindowState:
    part = part_dir / f"part-{st.sittings:03d}.ndjson"
    part_dir.mkdir(parents=True, exist_ok=True)
    collected = 0
    lo = st.next_block
    with part.open("w", encoding="utf-8") as fh:
        while lo <= st.last_block and collected < rows_per_sitting:
            hi = min(lo + BLOCK_BATCH - 1, st.last_block)
            collected += _write_chunk(src, st.chain, lo, hi, fh)
            lo = hi + 1
    st.next_block = lo if collected < rows_per_sitting else lo - BLOCK_BATCH
    st.rows_so_far += collected
    st.sittings += 1
    st.complete = st.next_block > st.last_block
    return st


def _parse() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--chain", required=True)
    ap.add_argument("--day", required=True)
    ap.add_argument("--remote", default="rugmunch-b2:rmi-chain-lake-90d/parquet")
    ap.add_argument("--rows-per-sitting", type=int, default=2_000_000)
    ap.add_argument("--max-sittings", type=int, default=1)
    ap.add_argument("--publish", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    return ap.parse_args()


def _run(src: EnvioSource, st: WindowState, a: argparse.Namespace, part_dir: Path) -> WindowState:
    for _ in range(max(1, a.max_sittings)):
        if st.complete:
            break
        st = _sit(src, st, a.rows_per_sitting, part_dir)
        save_state(STATE_DIR, st)
        print(f"sitting {st.sittings}: rows={st.rows_so_far} next={st.next_block} complete={st.complete}")
    return st


def _publish(a: argparse.Namespace, part_dir: Path) -> int:
    rows = assemble_parts(part_dir)
    if not rows:
        print("REFUSING: complete but 0 rows")
        return 1
    spec = UnitSpec(chain=a.chain, table="evm_transfers", date=a.day, expected_rows=len(rows))
    res = write_unit(spec, rows, remote=a.remote)
    print(f"published rows={res.rows} bytes={res.bytes_written} key={res.key} parts_cleared={clear_parts(part_dir)}")
    return 0


def main() -> int:
    a = _parse()
    src = EnvioSource()
    if not src.available():
        print("ENVIO_RPC_TOKEN missing")
        return 2
    day = dt.date.fromisoformat(a.day)
    st = _open_day(src, a.chain, day)
    part_dir = STATE_DIR / "parts" / f"{a.chain}__evm_transfers__{a.day}"
    print(f"{a.chain} {a.day}: blocks {st.next_block}..{st.last_block} complete={st.complete} rows={st.rows_so_far}")
    if a.dry_run:
        return 0
    st = _run(src, st, a, part_dir)
    if not st.complete:
        print("NOT complete — re-run the same command to resume")
        return 2
    if not a.publish:
        print("complete; pass --publish to upload")
        return 0
    return _publish(a, part_dir)


if __name__ == "__main__":
    raise SystemExit(main())
