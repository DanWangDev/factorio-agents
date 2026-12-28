# 0002. Base-game Docker runtime and read-only entrypoint copy

## Status

Accepted on 2026-12-28.

## Context

This project targets vanilla Factorio 2.0 base game with reproducible headless runs on Windows, macOS, and Linux, plus optional desktop client spectating over LAN. Four runtime hazards break a naive Docker setup:

1. Official `factoriotools/factorio` images bundle `space-age`, `quality`, and `elevated-rails` and rewrite `/factorio/mods/mod-list.json` to enable them unless `DLC_SPACE_AGE=false` is set.
2. Factorio's default `server-settings.json` sets `auto_pause: true`, which freezes `game.tick` whenever zero human players are connected.
3. The container entrypoint runs `chown` as UID `845` over `/factorio`, which corrupts host file permissions or fails on Windows and Linux bind mounts placed inside `/factorio`.
4. Windows Steam clients commonly listen on TCP/UDP port `27015`, colliding with Factorio's default RCON port.

## Decision

Standardize the server runtime in `docker-compose.yml` and `server/`:

1. Pin `factoriotools/factorio:${FACTORIO_VERSION:-2.1.28}` with `platform: linux/amd64` for parity across x86_64 and Apple Silicon hosts, and set `DLC_SPACE_AGE=false`.
2. Persist saves and runtime state in a named Docker volume (`factorio_data:/factorio`). Mount git-tracked `./server` and `./mod` read-only outside `/factorio` at `/repo/server:ro` and `/repo/mod:ro`.
3. Run `server/entrypoint.sh` before `exec /docker-entrypoint.sh "$@"` to copy `server-settings.json`, `map-gen-settings.json`, `mod-list.json`, and `mod/agent_bridge` (when present) into `/factorio/`, and write `/factorio/config/rconpw` using `printf '%s' "$RCON_PASSWORD"` without trailing newlines.
4. Bind RCON to localhost `127.0.0.1:${RCON_PORT:-27025}:27015/tcp` to avoid Windows Steam `27015` collisions and block external network access, while exposing LAN multiplayer on `34197:34197/udp`.
5. Configure `server/config/server-settings.json` with `auto_pause: false`, `require_user_verification: false`, and `visibility: { "public": false, "lan": true }`. Pin `seed: 424242` and `peaceful_mode: true` in `server/config/map-gen-settings.json`. Enforce LF line endings across tracked files via `.gitattributes`.

## Alternatives considered

- **Direct bind mounts onto `/factorio/config` and `/factorio/mods`.** Container UID `845` `chown` fails on restricted host filesystems or leaves permission noise in the git working tree.
- **Floating `:stable` Docker tag.** Automatically shifts the server patch version on image pull, causing version-mismatch disconnects for desktop Factorio spectators.
- **Local Steam Factorio binary as the primary runtime.** Requires a licensed local install and desktop setup, preventing reproducible CI and fresh-clone onboarding.
- **Binding RCON to `0.0.0.0:27015`.** Collides with Steam on Windows and exposes unencrypted RCON control to the local network.

## Consequences

- Any workstation with Docker and Python boots the exact same vanilla `2.1.28` world (`script.active_mods == {"base": "2.1.28"}`) with active 60 UPS ticking and deterministic world resets (`scripts/reset_world.py`).
- Host repository files stay read-only to the container and never suffer UID `845` ownership changes.
- Live mod edits require syncing into `/factorio/mods` via `scripts/dev.py reload-mod` or container restart rather than instant bind-mount writes.
- Human desktop spectators must run Factorio `2.1.28` with Space Age disabled to join `127.0.0.1:34197`.
