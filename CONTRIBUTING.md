# Contributing

This guide covers branch naming, Conventional Commits for Release Please, Architecture Decision Records, local verification commands, and the isolated three-agent protocol.

## Branch naming

Branch from an up-to-date `main` using one of these prefixes:

- `feat/<slug>` for new capabilities or planned delivery units (`PR-1` through `PR-6`)
- `fix/<slug>` for bug fixes
- `docs/<slug>` for documentation or ADR-only updates
- `ci/<slug>` for workflow or release automation changes
- `chore/<slug>` for maintenance tasks that do not change production behavior

## Conventional Commits and Release Please

This repository uses Release Please (`.github/workflows/release-please.yml`, `release-please-config.json`, and `.release-please-manifest.json`) to update versions and `CHANGELOG.md` when commits land on `main`. Pull request titles are validated in `.github/workflows/ci.yml` against:

```text
^(feat|fix|docs|style|refactor|perf|test|build|ci|chore|revert)(\([a-z0-9._-]+\))?(!)?: .+
```

Because `release-please-config.json` enables `bump-minor-pre-major` and `bump-patch-for-minor-pre-major` while the package version is `0.x.y`, commits map to version bumps as shown below:

| Commit example | Pre-1.0 bump (`0.x.y`) | Post-1.0 bump (`1.x.y`) | Appears in `CHANGELOG.md` |
| :--- | :--- | :--- | :--- |
| `fix(rcon): close socket on read timeout` | Patch (`0.1.0` to `0.1.1`) | Patch (`1.0.0` to `1.0.1`) | Yes (Bug Fixes) |
| `feat(mod): add tick-timed mining task` | Patch (`0.1.0` to `0.1.1`) | Minor (`1.0.0` to `1.1.0`) | Yes (Features) |
| `feat(api)!: change direction values to strings` | Minor (`0.1.0` to `0.2.0`) | Major (`1.0.0` to `2.0.0`) | Yes (Breaking Changes) |
| `docs(adr): add ADR 0005 release workflow` | None | None | No |
| `ci: add Python 3.12 unit test workflow` | None | None | No |
| `test(governance): verify bilingual README links` | None | None | No |

Use imperative, lowercase descriptions after the colon and omit trailing periods.

## Architecture Decision Records

Architectural choices live in [docs/adr/](docs/adr/README.md). Add a new ADR before or alongside any pull request that introduces a new protocol, changes runtime configuration, adds a subsystem, or alters delivery governance.

1. Pick the next four-digit sequence number (`NNNN-short-slug.md`).
2. Include the sections `Status`, `Context`, `Decision`, `Alternatives considered`, and `Consequences`.
3. Add a row for the new file to the index table in [docs/adr/README.md](docs/adr/README.md).
4. Do not rewrite an accepted ADR to hide history. Create a new ADR that supersedes it and update the old ADR's `Status` section with a link to the replacement.

## Local test commands

Run unit tests (zero Docker dependency) before committing:

```sh
python -m pytest -m unit -v -W error
```

Or through the project CLI:

```sh
python scripts/dev.py test
```

For live server and performance verification (requires Docker Engine or Docker Desktop):

```sh
python scripts/dev.py up
python scripts/probe_rcon.py
python scripts/dev.py doctor
python scripts/reset_world.py
```

See [docs/setup-server.md](docs/setup-server.md) for server troubleshooting and [docs/test-plan.md](docs/test-plan.md) for the full test matrix across `PR-1` through `PR-6`.

## Three-agent isolation protocol

To prevent self-review bias, every feature pull request follows strict zero-shared-context separation across three roles defined in [AGENTS.md](AGENTS.md):

1. **Dev Agent** implements the branch and commits with Conventional Commits.
2. **Review Agent** starts a fresh session with zero conversation history from Dev Agent, inspects only `git diff main...HEAD`, repository files, and ADRs, and issues an `Approve` or `Changes requested` verdict.
3. **Testing Agent** starts a fresh session with zero conversation history from Dev Agent or Review Agent, executes the unit, live, and performance checks directly against the branch checkout, and reports raw measured evidence.

Record all three sign-offs and raw verification results in the pull request body using `.github/PULL_REQUEST_TEMPLATE.md`.
