#!/bin/bash
# AI Test Oracle Policy — advisory check (see docs/AI-TEST-ORACLE-POLICY.md)
# Warns when staged test files touch critical paths without oracle evidence.
# Non-blocking by design; repos promote to blocking via .lefthook.local.yml.

set -uo pipefail

CRITICAL_FILE=".critical-paths"
[ -f "$CRITICAL_FILE" ] || exit 0 # repo hasn't opted in yet

STAGED="${1:-}"
[ -z "$STAGED" ] && exit 0

WARN=0
HITS=""
while IFS= read -r pattern; do
    [ -z "$pattern" ] && continue
    # shellcheck disable=SC2001
    MATCHED=$(echo "$STAGED" | sed 's/ /\n/g' | grep -E "^$pattern" | head -3 || true)
    if [ -n "$MATCHED" ]; then
        if [ "$WARN" -eq 0 ]; then
            echo "⚠️  AI Test Oracle Policy: staged tests touch critical paths:"
            WARN=1
        fi
        HITS="$HITS$MATCHED"$'\n'
    fi
done <"$CRITICAL_FILE"

if [ "$WARN" -eq 1 ]; then
    echo "$HITS"
    cat <<'EOF'
   Required per policy:
     1. Independent oracle — different agent/model OR Crucible adversarial pass
     2. Mutation-score delta stated in PR (vs MUTATION_BASELINE.md)
     3. No tautological assertions (truthiness-only, assert-not-500, self-mocks)
   Full policy: standards/docs/AI-TEST-ORACLE-POLICY.md
EOF
fi
exit 0
