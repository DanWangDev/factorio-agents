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
