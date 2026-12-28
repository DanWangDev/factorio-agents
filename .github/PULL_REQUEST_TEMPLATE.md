## Why

State the user or engineering problem this change solves.

## What changed

- Summarize the concrete files, behaviors, or contracts changed.

## Verification

- [ ] Unit: `pytest -m unit -v -W error` (paste pass count and timing)
- [ ] Live: Docker Factorio base-game server check (paste command and measured output, or mark `N/A` for non-runtime changes)
- [ ] Perf: Latency, tick rate, or memory check (paste measured numbers, or mark `N/A` for non-runtime changes)

## Isolated agent sign-off

- [ ] Dev Agent: implemented changes on a dedicated feature branch and committed using Conventional Commits
- [ ] Review Agent: fresh session with zero shared history from Dev Agent reviewed `git diff main...HEAD`, repo files, and ADRs, and issued an Approve verdict
- [ ] Testing Agent: fresh session with zero shared history from Dev Agent or Review Agent ran independent verification against the branch checkout and reported raw measured evidence

## Linked ADRs and docs

- List relevant files in `docs/adr/`, `docs/plan.md`, or user guides.
