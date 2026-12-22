#!/usr/bin/env python3
"""Lake campaign — fill missing 90-day lake days from a provider, resumable.

For each chain/table it lists the date partitions present under the lake
remote, computes the missing days of the window, and for each missing day
drives ``sqd-window-day.py --publish`` (fetch in sittings -> write_unit ->
direct to B2, local parts cleared). A portal 529 is retried with backoff; a
day that still fails is recorded in the state file and the campaign moves on.

Direct-to-B2 by construction: the only local bytes are the sitting's part
files under the state dir, removed by ``clear_parts`` after ``write_unit``
verifies and uploads the day. The server keeps no day after publish; B2's
91-day lifecycle deletes one night per night (rmi-chain-lake-90d rev8).

Run:  lake_campaign.py [--days 90] [--chains a,b] [--table internal_transfers]
                       [--max-days 3] [--sittings 2] [--dry-run]
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

REPO = Path(__file__).resolve().parents[1]
DEFAULT_REMOTE = "rugmunch-b2:rmi-chain-lake-90d/parquet"
STATE = Path(os.environ.get("LAKE_CAMPAIGN_STATE", "/var/lib/chain-indexer/lake-campaign-state.json"))
RETRYABLE = ("portal overloaded", "HTTP 529", "HTTP 429", "HTTP 529")


def _window(days: int) -> list[dt.date]:
    end = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
    return [end - dt.timedelta(days=i) for i in range(days - 1, -1, -1)]


def _present(remote: str, chain: str, table: str) -> set[str]:
    # remote already ends at the parquet root (rugmunch-b2:rmi-chain-lake-90d/parquet);
    # a second /parquet here made every chain read present=0 (measured 2026-12-20).
    url = f"{remote}/{chain}/{table}/"
    p = subprocess.run(["rclone", "lsf", "--dirs-only", url], capture_output=True, text=True)
    if p.returncode != 0:
        print(f"lsf failed {chain}/{table}: {p.stderr.strip()[:160]}", flush=True)
        return set()
    return {ln.strip().strip("/") for ln in p.stdout.splitlines() if ln.strip()}


def _sqd_chains() -> list[str]:
    sys.path.insert(0, str(REPO))
    from lite_indexer.query.provider_capabilities import provider_matrix

    m = provider_matrix()
    # 2026-12-22: bitcoin is in the matrix (sqd logs) but sqd-window-day has no bitcoin
    # adapter — it failed KeyError on every run. Excluded here, not by the caller.
    return sorted(
        c for c, s in m.items() if ("sqd" in s["logs"] or "sqd" in s["traces"]) and c != "bitcoin"
    )


def _load_state() -> dict:
    try:
        return json.loads(STATE.read_text())
    except Exception:
        logger.debug("lake_campaign_state_unreadable")
        return {}


def _save_state(state: dict) -> None:
    STATE.parent.mkdir(parents=True, exist_ok=True)
    STATE.write_text(json.dumps(state, indent=1, sort_keys=True))


@dataclass(frozen=True)
class DayJob:
    """Everything one missing day needs: the day itself plus the run knobs."""

    chain: str
    table: str
    day: dt.date
    sittings: int
    backoff: float
    rows_per_sitting: int = 2_000_000
    cooldown: float | None = None
    passes: int = 1


def _last_line(out: str) -> str:
    """Last non-empty output line, bounded — the line that names a failure."""
    return out.strip().splitlines()[-1][:140] if out.strip() else ""


def _failure_detail(out: str, rc: int) -> str:
    """The last output line naming a failure, else the exit code as text."""
    return _last_line(out) or str(rc)


def _classify_pass(rc: int, out: str) -> str:
    """published | partial | retry | failed:<why> for one sqd-window-day pass."""
    if rc == 0:
        return "published" if "published rows=" in out else "partial"
    if rc == 2:
        return "partial"
    if any(tok in out for tok in RETRYABLE):
        return "retry"
    return f"failed: {_failure_detail(out, rc)}"


def _one_pass(cmd: list[str], env: dict[str, str], backoff: float) -> str | None:
    """Run one subprocess pass; None = retryable or partial (caller continues)."""
    p = subprocess.run(cmd, capture_output=True, text=True, env=env)
    outcome = _classify_pass(p.returncode, (p.stdout or "") + (p.stderr or ""))
    if outcome == "retry":
        time.sleep(backoff)
        return None
    if outcome == "partial":
        return None
    return outcome


def _run_day(job: DayJob) -> str:
    """Run up to ``job.sittings`` sittings of one day in ONE process.

    ``--max-sittings`` is passed through so sqd-window-day loops the sittings
    itself (spawning one process per sitting paid a fresh interpreter and TLS
    setup every 50k rows). Exit 2 = sittings exhausted, state saved, resumable.
    """
    cmd = [
        sys.executable,
        str(REPO / "scripts" / "sqd-window-day.py"),
        "--chain",
        job.chain,
        "--table",
        job.table,
        "--day",
        job.day.isoformat(),
        "--publish",
        "--rows-per-sitting",
        str(job.rows_per_sitting),
        "--max-sittings",
        str(max(1, job.sittings)),
    ]
    env = dict(os.environ)
    if job.cooldown is not None:
        env["SQD_SIT_COOLDOWN"] = str(job.cooldown)
    last = "partial"
    for _ in range(max(1, job.passes)):
        outcome = _one_pass(cmd, env, job.backoff)
        if outcome is not None:
            return outcome
        last = "partial"
    return last


def _job_for(a: argparse.Namespace, chain: str, day: dt.date) -> DayJob:
    """The DayJob one canonical day of this campaign run needs."""
    return DayJob(
        chain=chain,
        table=a.table,
        day=day,
        sittings=a.sittings,
        backoff=a.backoff,
        rows_per_sitting=a.rows_per_sitting,
        cooldown=a.cooldown,
        passes=a.passes,
    )


def _run_chain(chain: str, todo: set[str], a: argparse.Namespace, state: dict) -> int:
    """Fill up to ``a.max_days`` missing days for one chain; 1 when any failed."""
    present = _present(a.remote, chain, a.table)
    missing = sorted(todo - present)
    print(f"{chain}: present={len(present)} missing={len(missing)} window={a.days}d", flush=True)
    if a.dry_run or not missing:
        return 0
    rc = 0
    for d in missing[: a.max_days]:
        res = _run_day(_job_for(a, chain, dt.date.fromisoformat(d)))
        state.setdefault(chain, {})[d] = res
        print(f"  {chain} {d}: {res}", flush=True)
        _save_state(state)
        if res.startswith("failed"):
            rc = 1
    return rc


def _parse(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--chains", default="")
    ap.add_argument("--table", default="evm_transfers", help="evm_transfers (logs) or internal_transfers (traces)")
    ap.add_argument("--remote", default=DEFAULT_REMOTE)
    ap.add_argument("--max-days", type=int, default=3, help="missing days to attempt per chain per run")
    ap.add_argument("--sittings", type=int, default=2, help="sittings per day per run (resumable)")
    ap.add_argument(
        "--rows-per-sitting",
        type=int,
        default=2_000_000,
        help="rows per sitting passed to sqd-window-day (default 2M; 50k was 94%% sleep)",
    )
    ap.add_argument(
        "--cooldown",
        type=float,
        default=None,
        help="SQD_SIT_COOLDOWN seconds between sittings (default 30; 0-2 when the portal is healthy)",
    )
    ap.add_argument(
        "--passes", type=int, default=1, help="subprocess passes per day (each pass runs --sittings sittings)"
    )
    ap.add_argument("--backoff", type=float, default=30.0)
    ap.add_argument("--dry-run", action="store_true")
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    a = _parse(argv)
    chains = [c.strip() for c in a.chains.split(",") if c.strip()] or _sqd_chains()
    todo = {d.isoformat() for d in _window(a.days)}
    state = _load_state()
    rc = 0
    for chain in chains:
        rc = max(rc, _run_chain(chain, todo, a, state))
    _save_state(state)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
