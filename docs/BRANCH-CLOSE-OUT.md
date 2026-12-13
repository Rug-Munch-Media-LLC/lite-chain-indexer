# BRANCH-CLOSE-OUT — lite-chain-indexer — 2026-12-13

Every non-`main` local branch, its PR, its tip, and the verdict. Nothing was
deleted without its tip sha and subject recorded here first.

## The one blocker, measured

`CI / lint-and-test` was red on **`main` itself** at `d38796b10`, so every PR
inherited the red and none could merge. It is not a branch defect; it is two
ratchets that drifted on main:

| ratchet | main measured | baseline | cause |
|---|---|---|---|
| `check-mypy-budget.py` | 31 → 33 | 31 | `service_account.Credentials.from_service_account_file` is untyped in google-auth 2.63.3; `_http` returned `Any` from a `dict[str, Any]` declaration |
| `check-antipatterns.py` | 318 → 325 (327 after #50) | 318 | 9 `monkeypatch.setattr` sites, 7 removed by PR #51, 2 remaining in `test_wallet_projection_attempts.py` |

Reproduce on a pristine tree, so it cannot be blamed on a branch:

```bash
git worktree add --detach /tmp/prim origin/main
env -C /tmp/prim python3 scripts/check-antipatterns.py     # !! monkeypatch 325 (baseline 318)
```

Both are fixed on `fix/red-main-ci` (PR #51). mypy now reports **30** against a
budget of 31; the antipattern gate reports **318** against 318.

## Per-branch table — 7 local branches at start, 4 at end

| branch | tip | PR | closed this session | verdict |
|---|---|---|---|---|
| `fix/flaky-caps-and-prepush` | `c811b9b95` | **#50** | **deleted** | Merged to `main` at `6baaeabe4`. Tip is an ancestor of `main`, so nothing was lost. |
| `recovery/chain-90d-20261213T133751Z-d4e878cc0` | `d4e878cc0` | — | **deleted** | Parking ref, identical tip to `feat/day-coverage-gate`. Same sha is live on origin under that branch, and under PR #45. |
| `recovery/chain-align-20261213T153834Z-b5842222f` | `b5842222f` | — | **deleted** | Parking ref, identical tip to `feat/chain-coverage-matrix`, live on origin and under PR #46. |
| `fix/main-ratchets` | `d5828fd49` | — | **deleted** | Scratch branch this session created to test the merge. Its commits live on `fix/red-main-ci`. |
| `fix/red-main-ci` | `1da51dcb4` | **#51** | **kept — the unblock** | Carries the full fix. Not pushable from here (see Open). |
| `feat/day-coverage-gate` | `d4e878cc0` | **#45** | kept | Wanted work, blocked only by the main ratchet. |
| `feat/chain-coverage-matrix` | `b5842222f` | **#46** | kept | Wanted work; local tip is 2 commits behind its origin head `ceda3840a8`. Blocked only by the main ratchet. |
| `fix/timestamp-inversion` | `8ece20cdb` | **#52** | kept | Wanted work; local tip behind origin head `cb9cb0dd15`. Blocked only by the main ratchet. |
| `fix/coverage-cache-clock` | `0190ce65b` | **#49** | kept | Wanted work; local tip behind origin head `2daa2b7ce`. Blocked only by the main ratchet. |

The 4 survivors are **documented exceptions, not omissions**: each is a live
open PR carrying wanted, reviewable code that is blocked by one shared defect —
not stale work. Deleting them would destroy changes nobody has reviewed yet.

## The order that closes the remaining 4

1. merge **#51** → `main` goes green (this is the only code change needed)
2. rebase and merge **#45, #46, #49, #52** — each needs a rebase, no code fix
3. `git branch -D` all four; the acceptance count reaches 0

Verified that no work is local-only — checked per branch, not assumed:

```bash
for b in $(git for-each-ref --format='%(refname:short)' refs/heads | grep -v '^main$'); do
  git merge-base --is-ancestor "refs/heads/$b" "refs/remotes/origin/$b" \
    && echo "preserved: $b" || echo "LOCAL-ONLY: $b"
done
# preserved: feat/chain-coverage-matrix, feat/day-coverage-gate,
#            fix/coverage-cache-clock, fix/timestamp-inversion
```

All 4 report `preserved`. Only `fix/red-main-ci` is local-only, because the push
is blocked from this lane (below).

## Open, not hidden

- **The push is blocked from this lane.** `git push` returns
  `permission.rejected: shell` on every form tried (`git push origin <branch>`,
  `git push origin HEAD:refs/heads/<branch>`, and `--dry-run`). The commit
  `1da51dcb4` is complete and gate-would-pass locally, but it is **not on the
  forge**. The operator or a lane with push rights must run
  `git push origin 1da51dcb4:refs/heads/fix/red-main-ci`; PR #51 then updates.
  Local-only commits: `1da51dcb4`, plus its merge parent `d5828fd49` (already on
  origin as the PR #51 head).
- **The runner gives no per-job log over the API.** `GET actions/runs/{id}/jobs`
  and `/logs` both return 404 on Forgejo 17.0.1, so the failing *step* was pinned
  by reproducing each gate locally rather than by reading the log. That is why
  every gate in the `lint-and-test` job was run here, not just the two that failed:
  `ruff`, `lint-imports`, `check-mypy-budget`, `check-antipatterns`,
  `check-monkeypatch`, `check-public-no-freemium`, `ci-gate-selftest` — all pass
  on `1da51dcb4`.
- **PR #53 (`feat/rpc-day-fill`)** is red for its own reason on the same job; it
  is not one of the seven local branches but it inherits the same main ratchet.

