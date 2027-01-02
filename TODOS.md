# Deferred items (TODOS)

Items deferred during `/autoplan` review (CEO, Design, DX, and Eng phases). Each entry records why it was deferred and what triggers pulling it into scope.

## Gameplay and simulation

- **Automated biter combat AI and turret defense.** Dev and CI worlds run with `peaceful_mode = true` in `map-gen-settings.json`. Pull into scope once multi-agent smelting and Green Science automation are stable.
- **Train signaling and full blueprint string compiler.** High Factorio 2.0 API complexity; defer until basic belt and inserter automation works reliably with real LLMs (also tied to User Challenge 3 on spatial macros).
- **Space Age DLC support (`space-age`, `quality`, `elevated-rails`).** Explicitly out of scope for this base-game Factorio 2.0 project.

## UI and observability

- **Mobile phone (`< 640px`) responsive dashboard layout.** Watching and intervening in a desktop Factorio server is a desktop or split-screen workflow; `< 1280px` down to `640px` is covered in `PR-5`.
- **Standalone `DESIGN.md` design system file.** Factorio Industrial Dark tokens live in `docs/plan.md` and `dashboard/` CSS variables until the UI expands beyond one app.
- **High-frequency UDP event push (`helpers.send_udp` / `--enable-lua-udp`).** 1 to 2 Hz RCON polling covers monitoring without UDP packet-drop complexity; revisit only if 10 to 30 Hz live animation telemetry is needed.

## Developer experience and distribution

- **Publishing packages to PyPI or npm.** Local `uv sync` and `npm ci` replay is sufficient for v1.
- **Non-Python client SDKs (Go, Rust, TypeScript).** The frozen FastAPI REST API and MCP server already support any language or client.
- **Lua static linter (`luacheck`) in CI.** Optional local syntax check; add to GitHub Actions once the repo has CI configured.

## Control architectures and evaluation (Phase 2)

See [ADR 0006](docs/adr/0006-tiered-control-frequency-and-policy-agnostic-broker.md) for the locked three-tier control-frequency boundary.

- **PR-7: World interrupts, batch RPC, and 60 Hz reflexes.** *(Completed)* Additive `EventEnvelope.kind = "world_event"` push events, non-blocking `batch` RPC for `2`–`15 Hz` fast-loop policies, and in-Lua survival reflexes.
- **PR-8 – PR-10: Milestone DAG, long-horizon control plane, inter-bot comms, and browser ops console.** *(Completed)* Deterministic `MilestoneDagReconciler`, live swarm control plane, `message_agent` speech bubbles & 3s comm lines, Tab 4 Live Logs + LLM Decision Inspector, and interactive console controls.
- **PR-11 – PR-13: Lifecycle macros, Red+Green Science planned base, full-height DAG workspace, unified blocked queue, Bot Comms feed, and real Chrome CDP verifier.** *(Completed)* Broker lifecycle macros (`POST /api/world/reset`, `/api/swarm/launch|stop|runner`, 5-step `/api/macros/reset-and-run`), upfront 5-district `green_science` swarm preset, full-height `2D Map | DAG Graph | Split` SVG DAG + Node Inspector, 6-category Blocked Queue, right-rail Bot Comms Feed, unified Mission Control Modal, and `scripts/verify_dashboard_browser.py`.

## Phase 3 future items

- **Multi-save checkpoint browser & rollback UI.** Surface saved server checkpoints (`GET /api/checkpoints`) in the dashboard so operators can inspect, compare, and load historical saves without touching the CLI.
- **Belt logistics & automated perimeter turret defense ladder.** Extend `examples/gemini_swarm.py` with full belt-routed main-bus lines and active perimeter ammo replenishment for non-peaceful worlds.
- **Cross-run benchmark & replay diff viewer.** Side-by-side SQLite run comparison comparing time-to-milestone, LLM USD spend, token efficiency, and fault-recovery latency across models and prompt revisions.
- **CI screenshot baseline diffing on top of `scripts/verify_dashboard_browser.py`.** Extend the zero-Docker headless Chrome CDP verifier with optional pixel-diff screenshot archives in GitHub Actions.
