#!/bin/sh
set -eu

if [ -z "${RCON_PASSWORD:-}" ]; then
  echo "error: RCON_PASSWORD is empty; set RCON_PASSWORD in .env" >&2
  exit 1
fi

mkdir -p /factorio/config /factorio/mods

cp /repo/server/config/server-settings.json /factorio/config/server-settings.json
cp /repo/server/config/map-gen-settings.json /factorio/config/map-gen-settings.json
cp /repo/server/mods/mod-list.json /factorio/mods/mod-list.json

if [ -d /repo/mod/agent_bridge ]; then
  rm -rf /factorio/mods/agent_bridge
  cp -r /repo/mod/agent_bridge /factorio/mods/agent_bridge
fi

printf '%s' "$RCON_PASSWORD" > /factorio/config/rconpw

exec /docker-entrypoint.sh "$@"
