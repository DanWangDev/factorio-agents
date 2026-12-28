# Run the headless Factorio base-game server

This guide shows how to start the Docker Factorio 2.1.28 base-game server, verify RCON latency and tick rate, reset the world save, and join from a desktop Factorio client.

## Prerequisites

Install these tools before you start:

- Docker Engine or Docker Desktop with Compose v2 (`docker compose version`)
- Python 3.11 or newer

## Boot the server

1. Copy `.env.example` to `.env` and set a local `RCON_PASSWORD` value if you want a custom password.
2. Start the server and wait for RCON readiness:

```sh
python scripts/dev.py up
```

If `.env` does not exist, `scripts/dev.py up` copies `.env.example` to `.env` with LF line endings before starting Docker Compose.

You can also run Docker Compose directly after creating `.env`:

```sh
docker compose up -d
```

The container maps host RCON `127.0.0.1:27025` (configurable via `RCON_PORT` in `.env`, avoiding Steam's default `27015`) to container port `27015` (TCP), and maps game traffic to port `34197` (UDP). It mounts `./server` and `./mod` read-only at `/repo/` and copies configs into the `factorio_data` Docker volume through `server/entrypoint.sh` so container UID `845` never modifies host files.

## Probe RCON and latency

Run the RCON probe after the container finishes generating the initial save:

```sh
python scripts/probe_rcon.py
```

The probe checks three requirements:

- `script.active_mods` includes `base` and excludes `space-age`, `quality`, and `elevated-rails`.
- Two `game.tick` readings 1 second apart advance by at least 30 ticks.
- Twenty sequential RCON round trips complete with p95 latency at or below 100 ms.

Pass `--allow-slow` to print latency numbers without failing on the 100 ms p95 limit. Pass `--json` for machine-readable output.

Run `python scripts/dev.py doctor` if the probe fails. The command checks `.env`, the Docker daemon, container state, RCON authentication, active mods, and tick advancement.

## Reset the world

To wipe the save inside the `factorio_data` volume and regenerate the deterministic seed (`424242`, `peaceful_mode: true`):

```sh
python scripts/reset_world.py
```

The script stops the `factorio` container, deletes `/factorio/saves/*.zip` in a one-off container, restarts `factorio`, waits for RCON readiness, and sends a best-effort `POST http://127.0.0.1:8000/api/reset` if the bridge server is running.

You can also run `python scripts/dev.py reset`.

## Stop the server

Run this command to stop and remove the container while keeping the `factorio_data` volume:

```sh
python scripts/dev.py down
```

## Join from a desktop Factorio client

Your desktop Factorio client must match `FACTORIO_VERSION` in `.env` (`2.1.28` by default) and run with Space Age disabled.

1. Open Factorio on your machine and disable `space-age`, `quality`, and `elevated-rails` under **Mods** if they are enabled.
2. Select **Multiplayer**, then **Connect to address**.
3. Enter `127.0.0.1:34197` (or the LAN IP address of the host machine on port `34197`) and select **Connect**.

User verification is disabled in `server/config/server-settings.json`, and `visibility.lan` is enabled for local play.
