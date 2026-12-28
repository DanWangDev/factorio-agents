# Factorio multi-agent project

This project builds a reproducible single-agent and multi-agent setup that plays vanilla Factorio 2.0 (base game, no Space Age DLC) through the Factorio Lua runtime API, with a native in-game spectator overlay and a TypeScript Vite browser observability dashboard.

## Goal

Give one or more external AI agents a structured, deterministic interface to play Factorio 2.0 base game under hybrid rules (fair-play characters plus wide map inspection), while letting a human watch live inside Factorio with world-space overlays and monitor full factory and agent telemetry in a browser dashboard. Anyone with Docker, Python, and Node should be able to replay both live runs and recorded logs from this repository.

## Project status

Phase 0 (investigation and multi-phase delivery plan) is complete and all architectural choices are locked in [docs/plan.md](docs/plan.md#locked-decisions). Execution begins with `PR-1` (Dockerized Factorio 2.0 base-game server) once you give the go-ahead.

## Documentation

The documentation separates explanation from procedures so each file has one job.

- [docs/investigation.md](docs/investigation.md) explains how external agents communicate with Factorio 2.0, how native in-game overlays and factory telemetry work in Factorio 2.0, how the architecture fits multi-agent play, and what engine constraints shape the design.
- [docs/plan.md](docs/plan.md) contains the locked decisions, unified architecture, shared data shapes, dependency graph, and box-by-box verification plan for `PR-1` through `PR-6`.

## Local environment snapshot

Verified on this workstation during initial discovery:

- Git `2.50.0.windows.2`
- Python `3.14.0`
- Node.js `v24.11.1`
- Docker CLI `29.10.2` (daemon access was blocked inside the restricted shell, so container execution will be verified at the start of `PR-1`)
- Local Steam Factorio path `C:\Program Files (x86)\Steam\steamapps\common\Factorio\bin\x64\factorio.exe` was not found (either installed elsewhere or absent)
