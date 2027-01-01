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

EFFECTIVE_SEED="${MAP_GEN_SEED:-}"
EFFECTIVE_PEACEFUL="${MAP_GEN_PEACEFUL:-}"
OVERRIDE_FILE="/factorio/config/map-gen-override.json"

if [ -f "$OVERRIDE_FILE" ]; then
  if [ -z "$EFFECTIVE_SEED" ]; then
    EFFECTIVE_SEED="$(sed -n 's/.*"seed"[[:space:]]*:[[:space:]]*\([0-9][0-9]*\).*/\1/p' "$OVERRIDE_FILE" | head -n 1)"
  fi
  if [ -z "$EFFECTIVE_PEACEFUL" ]; then
    EFFECTIVE_PEACEFUL="$(sed -n 's/.*"peaceful_mode"[[:space:]]*:[[:space:]]*\(true\|false\).*/\1/p' "$OVERRIDE_FILE" | head -n 1)"
  fi
fi

if [ -n "$EFFECTIVE_SEED" ]; then
  if awk -v s="$EFFECTIVE_SEED" 'BEGIN { if (s ~ /^[0-9]+$/ && (s + 0) >= 0 && (s + 0) <= 4294967295) exit 0; exit 1 }'; then
    sed "s/\"seed\"[[:space:]]*:[[:space:]]*[0-9][0-9]*/\"seed\": $EFFECTIVE_SEED/" /factorio/config/map-gen-settings.json > /factorio/config/map-gen-settings.json.tmp
    mv /factorio/config/map-gen-settings.json.tmp /factorio/config/map-gen-settings.json
  else
    echo "error: invalid MAP_GEN_SEED '$EFFECTIVE_SEED' (expected uint32 0..4294967295)" >&2
    exit 1
  fi
fi

if [ -n "$EFFECTIVE_PEACEFUL" ]; then
  case "$EFFECTIVE_PEACEFUL" in
    true|false)
      sed "s/\"peaceful_mode\"[[:space:]]*:[[:space:]]*\(true\|false\)/\"peaceful_mode\": $EFFECTIVE_PEACEFUL/" /factorio/config/map-gen-settings.json > /factorio/config/map-gen-settings.json.tmp
      mv /factorio/config/map-gen-settings.json.tmp /factorio/config/map-gen-settings.json
      ;;
    *)
      echo "error: invalid MAP_GEN_PEACEFUL '$EFFECTIVE_PEACEFUL' (expected true or false)" >&2
      exit 1
      ;;
  esac
fi

if [ -d /repo/mod/agent_bridge ]; then
  rm -rf /factorio/mods/agent_bridge
  cp -r /repo/mod/agent_bridge /factorio/mods/agent_bridge
fi

printf '%s' "$RCON_PASSWORD" > /factorio/config/rconpw

exec /docker-entrypoint.sh "$@"
