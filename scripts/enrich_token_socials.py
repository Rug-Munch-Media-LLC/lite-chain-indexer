#!/usr/bin/env python3
"""Token socials/icons -> wallet_memory.token_socials (Dexscreener metadata).

One public function (main). Reads recent tokens from token_meta_ref that have no
socials row, batches 10 addresses per Dexscreener call, validates https-only
URLs, and inserts rows with the source name so any bad link is traceable to the
provider and date.

Idle is SUCCESS. The 5-minute timer runs ~288 times a day; when the backlog is
empty there is nothing to enrich and that is healthy. Exiting non-zero on an
empty queue marked the unit failed every run (measured 2026-12-05: "enriched 0
tokens" + exit 1 for hours), which trains people to ignore a red unit. Non-zero
is reserved for real errors: a ClickHouse insert failure or every batch failing.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

CH = ["docker", "exec", "-i", "rmi-clickhouse", "clickhouse-client"]
API = "https://api.dexscreener.com/latest/dex/tokens/"


def _q(sql: str) -> str:
    return subprocess.run(CH + ["--query", sql], capture_output=True, text=True).stdout


def _ok(url: str) -> str:
    url = (url or "").strip()
    return url if url.startswith("https://") else ""


def _rows() -> list[tuple[str, str]]:
    out = _q(
        "SELECT chain, token_address FROM wallet_memory.token_meta_ref "
        "WHERE token_address != '' AND (chain, token_address) NOT IN "
        "(SELECT chain, token_address FROM wallet_memory.token_socials) LIMIT 300"
    )
    return [tuple(line.split("\t")) for line in out.splitlines() if "\t" in line]


def _fetch(addrs: list[str]) -> list[dict]:
    req = urllib.request.Request(
        API + ",".join(addrs),
        headers={"Accept": "application/json", "User-Agent": "Mozilla/5.0 (X11; Linux x86_64)"},
    )
    with urllib.request.urlopen(req, timeout=20) as r:
        return (json.loads(r.read()) or {}).get("pairs") or []


def _best_pairs(pairs: list[dict], by_addr: dict) -> dict[str, dict]:
    best: dict[str, dict] = {}
    for p in pairs:
        base = ((p.get("baseToken") or {}).get("address") or "").lower()
        if base in by_addr and base not in best:
            best[base] = p
    return best


def _row(chain: str, raw: str, pair: dict) -> str:
    info = pair.get("info") or {}
    socials = {x.get("type", ""): _ok(x.get("url", "")) for x in info.get("socials") or []}
    websites = [_ok(w.get("url", "")) for w in info.get("websites") or []]
    return json.dumps(
        {
            "chain": chain,
            "token_address": raw,
            "icon_url": _ok(info.get("imageUrl", "")),
            "website": next((w for w in websites if w), ""),
            "twitter": socials.get("twitter", ""),
            "telegram": socials.get("telegram", ""),
            "source": "dexscreener",
        }
    )


def _collect(pairs: list[dict], by_addr: dict) -> list[str]:
    return [_row(*by_addr[addr], p) for addr, p in _best_pairs(pairs, by_addr).items()]


def _emit(lines: list[str]) -> bool:
    if not lines:
        return True
    proc = subprocess.run(
        CH + ["--query", "INSERT INTO wallet_memory.token_socials FORMAT JSONEachRow"],
        input="\n".join(lines),
        text=True,
        capture_output=True,
    )
    if proc.returncode != 0:
        print(proc.stderr[:200], file=sys.stderr)
    return proc.returncode == 0


def main() -> int:
    todo = _rows()
    if not todo:
        print("nothing to enrich")
        return 0
    by_addr = {a.lower(): (c, a) for c, a in todo}
    written = errors = 0
    for i in range(0, len(todo), 10):
        chunk = todo[i : i + 10]
        time.sleep(0.35)
        try:
            pairs = _fetch([a for _, a in chunk])
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            errors += 1
            print(f"batch failed: {exc}", file=sys.stderr)
            continue
        lines = _collect(pairs, by_addr)
        if _emit(lines):
            written += len(lines)
        else:
            errors += 1
    print(f"enriched {written} tokens ({errors} error(s))")
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
