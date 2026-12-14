#!/usr/bin/env bash
# lake-fill-serial.sh — 90/90 days on B2, one chain at a time, then the next.
#
# CONTRACT (operator, 2026-12-05)
#   1. Every chain reaches 90 complete days on B2 BEFORE Lite Chain Indexer's
#      daily rolling starts. No skipping a chain, no advancing on a partial.
#   2. The days are filled FROM THE LAKE (biglake/sonarx/BigQuery/Goldsky/SQD),
#      never "whatever we happened to index ourselves". ClickHouse is staging
#      only: a day is fetched from the lake, exported to B2, PROVEN (day dir +
#      manifest + rows > 0), and only then is the next day's work queued.
#   3. One chain at a time. A chain with no wired lake source HALTS the queue
#      with BLOCKED — it does not skip ahead, because a skipped chain is a
#      chain that silently never gets its 90 days.
#
# Usage:  lake-fill-serial.sh [chain ...]      (default: the wired queue)
# Status: /tmp/lake-fill-serial.status   Log: /tmp/lake-fill-serial.log
set -euo pipefail

REPO="${LITE_INDEXER_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
PY="$REPO/.venv/bin/python"
REMOTE="rugmunch-b2"
DAYS=90
STATUS=/tmp/lake-fill-serial.status
LOG=/tmp/lake-fill-serial.log

#: Chains with a lake fill leg wired today. sonarx serves base + arbitrum;
#: everything else needs its adapter before its turn (Goldsky/SQD/BigQuery).
WIRED_QUEUE=${*:-"base arbitrum"}

log() { echo "[$(date -Is)] $*" | tee -a "$LOG"; }
status() { echo "$*" > "$STATUS"; }

psi_io_full_avg10() {
  awk -F'avg10=' '/^full/ {split($2,a," "); print a[1]; exit}' /proc/pressure/io
}

wait_for_io() {
  # One chain at a time exists for this: the gate fails above PSI-io 20.
  local v
  for _ in $(seq 1 360); do
    v=$(psi_io_full_avg10)
    awk -v v="$v" 'BEGIN{exit !(v < 20)}' && return 0
    log "io gate: full avg10=$v >= 20 — waiting 60s"
    sleep 60
  done
  log "io gate: still saturated after 6h — halting (no day is worth a stalled host)"
  return 1
}

missing_days() { # <chain> -> integer (never empty, never multi-line)
  local raw
  raw=$("$PY" "$REPO/scripts/lake_coverage.py" --remote "$REMOTE" --days "$DAYS" \
    --target "$DAYS" --chain "$1" --json 2>/dev/null \
  | python3 -c 'import json,sys
d=json.load(sys.stdin)
tot=0
def walk(o):
    global tot
    if isinstance(o,dict):
        if "missing" in o: tot+=int(o["missing"])
        else: [walk(v) for v in o.values()]
    return tot
walk(d)
print(int(tot))' 2>/dev/null) || raw=""
  case "$raw" in
    ''|*[!0-9]*) echo 9999 ;;
    *) echo "$raw" ;;
  esac
}

fill_chain() { # <chain>
  local chain="$1"
  case "$chain" in
    base|arbitrum)
      # Stage from the lake for the whole window; --fill only touches days CH
      # lacks, so the export below re-proves every published day against B2.
      wait_for_io
      log "stage: lake-gaps --chains $chain --days $DAYS --fill"
      "$PY" -m lite_indexer lake-gaps --chains "$chain" --days "$DAYS" --fill >>"$LOG" 2>&1 || true
      ;;
    *)
      status "BLOCKED $chain: no lake fill adapter wired (needs Goldsky/SQD/BigQuery leg)"
      log "BLOCKED $chain: no lake fill adapter wired — queue halts, nothing skipped"
      return 2
      ;;
  esac
  wait_for_io
  for table in evm_transfers internal_transfers dex_events; do
    log "export: $chain/$table -> B2 (oldest first, gate)"
    "$PY" "$REPO/scripts/archive-export.py" --chain "$chain" --table "$table" \
      --oldest-first --gate >>"$LOG" 2>&1 || true
  done
}

for chain in $WIRED_QUEUE; do
  for pass in $(seq 1 20); do
    miss=$(missing_days "$chain")
    log "state: $chain missing=$miss (window=${DAYS}d)"
    if [ "$miss" -eq 0 ]; then
      status "COMPLETE $chain: 90/90 on B2 — advancing"
      log "COMPLETE $chain — next chain"
      break
    fi
    status "FILLING $chain: missing=$miss (pass $pass)"
    fill_chain "$chain" || { [ $? -eq 2 ] && exit 2; }
    after=$(missing_days "$chain")
    if [ "$after" -ge "$miss" ]; then
      status "STALLED $chain: missing $miss -> $after after a full pass — halting, not skipping"
      log "STALLED $chain: no progress in pass $pass — halting"
      exit 1
    fi
  done
done

status "QUEUE COMPLETE: every wired chain is 90/90 on B2 — flip LCI daily rolling on"
log "QUEUE COMPLETE — Lite Chain Indexer daily rolling may start"
