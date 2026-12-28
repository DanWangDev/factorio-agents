# Agent workflow and isolation rules

Every human and AI agent working in this repository follows these workflow rules.

## Branching and commits

1. Never commit directly to `main`. Create a dedicated branch from `main` using a typed prefix: `feat/<slug>`, `fix/<slug>`, `docs/<slug>`, `ci/<slug>`, or `chore/<slug>`.
2. Format every commit message and every pull request title as a Conventional Commit so Release Please computes versions and generates `CHANGELOG.md` accurately. Allowed types are `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`, and `revert`.
3. Keep all tracked text files on LF (`\n`) line endings. Do not introduce CRLF (`\r\n`).
4. Add or update an Architecture Decision Record in `docs/adr/` whenever a change alters system boundaries, transport protocols, runtime configuration, or delivery workflow.

## Strict zero-shared-context isolation

Every pull request must pass through three distinct agent roles running in separate sessions with zero shared conversation history. Passing Dev Agent transcripts or summaries into Review Agent or Testing Agent breaks isolation and invalidates sign-off.

### 1. Dev Agent

- Receives the task specification, `docs/plan.md`, and relevant ADRs.
- Implements the change on a dedicated feature branch and runs local checks while iterating.
- Commits clean Conventional Commits on the feature branch.
- Never issues the final code review verdict or the final acceptance test sign-off.

### 2. Review Agent

- Starts in a fresh session with zero shared conversation history from Dev Agent.
- Reads only `git diff main...HEAD`, the checked-out repository files, `docs/plan.md`, and `docs/adr/`.
- Audits correctness, contract compliance, security, documentation accuracy, and test coverage.
- Outputs concrete file-and-line findings and an explicit `Approve` or `Changes requested` verdict.
- If changes are requested, a Dev Agent session applies fixes, and a fresh Review Agent session verifies the updated diff.

### 3. Testing Agent

- Starts in a fresh session with zero shared conversation history from Dev Agent or Review Agent.
- Independently checks out or reads the feature branch and runs the required unit, live, and performance checks from `docs/test-plan.md` and `docs/plan.md`.
- Reports raw command invocations, exit codes, pass counts, and measured latency or tick numbers.
- Never edits application code to silence a failure. Reports failures back so a Dev Agent session can fix root causes.

## Merge sequence

Follow this sequence for every change:

1. Create a feature branch from `main`.
2. Complete implementation in a Dev Agent session.
3. Obtain an `Approve` verdict from an isolated Review Agent session.
4. Obtain passing measured verification evidence from an isolated Testing Agent session.
5. Open a pull request against `main` with a Conventional Commit title, fill `.github/PULL_REQUEST_TEMPLATE.md`, verify green GitHub Actions checks in `.github/workflows/ci.yml`, and merge to `main`.
6. Let `.github/workflows/release-please.yml` maintain the Release Please pull request and version tags from `main`.
