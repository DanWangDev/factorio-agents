# Using the Factorio MCP Server

`factorio-mcp` is an HTTP-only [Model Context Protocol (MCP)](https://modelcontextprotocol.io) server backed by `FastMCP`. It translates MCP tool calls into REST requests against the single-writer FastAPI bridge broker (`http://127.0.0.1:8000` by default) and never opens a second RCON connection to Factorio.

## Prerequisites

1. Start the Factorio `2.1.28` headless server:

```sh
python scripts/dev.py up
```

2. Install the bridge package in editable mode (registers the `factorio-bridge` and `factorio-mcp` CLI commands):

```sh
python -m pip install --no-deps --no-build-isolation -e ./bridge
```

3. Start the FastAPI bridge broker in a separate terminal:

```sh
factorio-bridge
```

You can also start `factorio-mcp` before Factorio or the broker is running: it starts cleanly, exposes its tool catalog and `factorio://guide`, and returns structured `BROKER_UNREACHABLE` hints until the broker comes online.

## CLI flags and environment variables

| Option | Env fallback | Default | Description |
| :--- | :--- | :--- | :--- |
| `--transport` | — | `stdio` | `stdio` (desktop/CLI clients) or `streamable-http` (remote/HTTP clients). |
| `--host` | — | `127.0.0.1` | Bind host for `--transport streamable-http`. |
| `--port` | — | `8080` | Bind port for `--transport streamable-http`. |
| `--broker-url` | `FACTORIO_BROKER_URL` | `http://127.0.0.1:8000` | Base URL of the FastAPI broker. |
| `--agent-id` | `FACTORIO_AGENT_ID` | *(auto-bound on `spawn_agent`)* | Default `agent_id` used when a tool omits `agent_id`. |
| `--expose-admin-tools` | — | `false` | Opt-in flag to register operator tools (`pause_agent`, `resume_agent`, `send_directive`, `toggle_overlay`, `reset_world`). |

## Client configuration snippets

Replace `/ABS/PATH/TO/factorio` (or `G:/gaming-agents/factorio` on Windows) with your local clone path, or point `command` directly at `factorio-mcp` if installed on `PATH`.

### Claude Desktop (`claude_desktop_config.json`)

```json
{
  "mcpServers": {
    "factorio": {
      "command": "python",
      "args": ["-m", "factorio_bridge.mcp_server", "--transport", "stdio"],
      "env": {
        "PYTHONPATH": "/ABS/PATH/TO/factorio/bridge/src",
        "FACTORIO_BROKER_URL": "http://127.0.0.1:8000"
      }
    }
  }
}
```

### Cursor (`.cursor/mcp.json`)

```json
{
  "mcpServers": {
    "factorio": {
      "command": "python",
      "args": [
        "-m",
        "factorio_bridge.mcp_server",
        "--transport",
        "stdio",
        "--broker-url",
        "http://127.0.0.1:8000"
      ],
      "env": {
        "PYTHONPATH": "/ABS/PATH/TO/factorio/bridge/src"
      }
    }
  }
}
```

### Gemini CLI (`~/.gemini/settings.json`)

```json
{
  "mcpServers": {
    "factorio": {
      "command": "python",
      "args": ["-m", "factorio_bridge.mcp_server", "--transport", "stdio"],
      "env": {
        "PYTHONPATH": "/ABS/PATH/TO/factorio/bridge/src",
        "FACTORIO_BROKER_URL": "http://127.0.0.1:8000"
      }
    }
  }
}
```

### Streamable HTTP mode

Start the HTTP MCP server:

```sh
factorio-mcp --transport streamable-http --host 127.0.0.1 --port 8080 --broker-url http://127.0.0.1:8000
```

Then point any streamable-HTTP MCP client to `http://127.0.0.1:8080/mcp`.

## Built-in gameplay guide (`factorio://guide`)

Clients that support MCP resources can read `factorio://guide` at session start. It provides:

- The recommended gameplay loop (`spawn_agent` -> `scan_resources` -> `move_to` -> `mine_nearest` -> `craft_item` -> `place_entity`).
- Factorio 2.1 coordinates (`+X` east, `+Y` south) and cardinal string directions (`"north"`, `"east"`, `"south"`, `"west"`).
- Fair-play rules (reach limits, tick-timed mining/crafting, `pick_up_entity` for buildings vs. `mine_nearest` for natural resources).
- Directive acknowledgement (`pending_directives` -> `acknowledge_directive`) and self-correcting error hints.

## Optional real-LLM smoke test

Install the optional LLM extra if you want to run the live multi-provider smoke test:

```sh
python -m pip install -e "./bridge[llm]"
python scripts/verify_pr4_llm_smoke.py
```

Set one of `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, or `GEMINI_API_KEY`. When none are set, `verify_pr4_llm_smoke.py` exits `0` cleanly with instructions.

## Troubleshooting

| Symptom | Cause | Fix |
| :--- | :--- | :--- |
| Tool returns `BROKER_UNREACHABLE` | FastAPI broker is not running or wrong `--broker-url` | Run `python scripts/dev.py up` and `factorio-bridge`, then verify `http://127.0.0.1:8000/api/health`. |
| Tool returns `NO_AGENT_BOUND` | No `agent_id` passed and `spawn_agent` has not been called | Call `spawn_agent(agent_id="eng-1")` first or set `FACTORIO_AGENT_ID`. |
| Tool returns `AGENT_PAUSED` | Operator paused the agent from the dashboard or admin API | Wait for the operator to resume the agent (or check `get_pending_directives`). |
| `pause_agent` or `reset_world` missing from tool list | Gameplay-only toolset is active by default | Restart `factorio-mcp` with `--expose-admin-tools` only for trusted operator clients. |
| `OUT_OF_REACH` or `COLLISION` errors | Character too far or target tile blocked | Follow the returned `error.hint` (walk with `move_to` or build at `details.nearest_valid_position`). |
