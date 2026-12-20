#!/usr/bin/env bash
# gate-verdict — run a gate and ALWAYS print its verdict.
#
# WHY THIS EXISTS (2026-12-17): the structure-gate step ran a gate and exited 1 with
# nothing in the job log but "Job failed". The reason had to be rediscovered locally
# on every run, which cost several full CI cycles re-deriving what the gate already
# knew. A gate whose output can vanish is not diagnosable, and a step that fails
# silently teaches people to stop reading CI.
#
# Every step that runs a gate calls this instead:
#     bash scripts/gate-verdict.sh <label> <command...>
# It prints `<label>: PASS` or `<label>: FAIL` plus the last lines of output, and
# exits with the gate's own status — so the verdict is in the log either way.
set -uo pipefail

LABEL="${1:-gate}"
[ "$#" -ge 2 ] || {
	echo "gate-verdict: usage: gate-verdict.sh <label> <command...>" >&2
	exit 2
}
shift

OUT="$(mktemp)"
trap 'rm -f "$OUT"' EXIT

"$@" >"$OUT" 2>&1
RC=$?

cat "$OUT"
if [ "$RC" -eq 0 ]; then
	echo "${LABEL}: PASS"
else
	echo "${LABEL}: FAIL (exit ${RC}) — last lines:" >&2
	tail -12 "$OUT" >&2
fi
exit "$RC"
