# 0005. Release Please automation and isolated three-agent workflow

## Status

Accepted on 2026-12-28.

## Context

When a single agent conversation implements a feature, reviews its own diff, and verifies its own test pass, shared conversation context introduces confirmation bias and hides unstated assumptions. At the same time, manual version bumps and hand-edited changelogs fall out of sync with merged pull requests as multi-phase work (`PR-1` through `PR-6`) progresses.

## Decision

Establish automated release governance and strict role isolation across all changes:

1. **Release Please and Conventional Commits.** Configure `release-please-config.json` (`release-type: "simple"`, `include-component-in-tag: false`, `bump-minor-pre-major: true`, `bump-patch-for-minor-pre-major: true`) and `.release-please-manifest.json` (starting at `0.1.0`), driven by `.github/workflows/release-please.yml` (`googleapis/release-please-action@v4`) on every push to `main`. Enforce Conventional Commits on pull request titles and run `pytest -m unit -v -W error` on Python 3.12 in `.github/workflows/ci.yml`.
2. **Feature-branch pull requests.** Never commit directly to `main`. Land work from typed topic branches (`feat/<slug>`, `fix/<slug>`, `docs/<slug>`, `ci/<slug>`, `chore/<slug>`) using `.github/PULL_REQUEST_TEMPLATE.md`.
3. **Strict zero-shared-context isolation across three agent roles.** Every pull request passes through three independent sessions with zero shared conversation history (codified in `AGENTS.md` and `CONTRIBUTING.md`):
   - **Dev Agent.** Implements the branch from the plan or specification and commits locally. Never issues final review approval or acceptance sign-off.
   - **Review Agent.** Runs in a fresh session with zero history from Dev Agent. Inspects only `git diff main...HEAD`, repository files, `docs/plan.md`, and `docs/adr/`, producing file-level findings and an `Approve` or `Changes requested` verdict.
   - **Testing Agent.** Runs in a fresh session with zero history from Dev Agent or Review Agent. Independently executes unit, live, and performance checks against the branch checkout and reports raw measured evidence.

## Alternatives considered

- **Single-session implement, self-review, and self-test.** Faster per turn, but retains implementation blind spots and can miss undocumented assumptions or brittle tests.
- **Manual semantic versioning and changelog editing.** Adds repetitive merge-conflict churn and frequently drifts from actual commits.
- **Direct pushes to `main` during early `0.x` development.** Bypasses automated CI title validation, unit test gates, and independent review history.

## Consequences

- Every merged PR carries an objective review verdict from a clean context and raw, reproducible verification evidence from an independent test session.
- `CHANGELOG.md` and GitHub Releases stay synchronized with merged Conventional Commits automatically.
- Each feature incurs extra coordination overhead to run three separate sessions before merge, traded deliberately for higher reliability across multi-subsystem work.
