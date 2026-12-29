"""Optional real-LLM smoke runner for PR-4 MCP tool ergonomics.

Supports OPENAI_API_KEY, ANTHROPIC_API_KEY, or GEMINI_API_KEY.
When no API key is configured, exits 0 with clear setup instructions.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import pathlib
import sys
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
for _p in (str(SCRIPTS_DIR), str(BRIDGE_SRC)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from verify_pr4_mcp import _broker_is_healthy, _EmbeddedBridgeServer  # noqa: E402

SYSTEM_PROMPT = (
    "You are playing vanilla Factorio 2.1 via MCP tools. "
    "Goal: spawn agent 'llm-1', find the nearest iron-ore patch with scan_resources, "
    "walk to it with move_to, and mine at least 3 iron-ore with mine_nearest. "
    "Stop and summarize once you have >= 3 iron-ore in inventory."
)


def _safe_parse_json(raw_text: str) -> Any:
    try:
        return json.loads(raw_text)
    except json.JSONDecodeError:
        return {"raw": raw_text}


def _detect_provider(requested: str | None) -> tuple[str | None, str | None]:
    candidates = [
        ("openai", "OPENAI_API_KEY"),
        ("anthropic", "ANTHROPIC_API_KEY"),
        ("gemini", "GEMINI_API_KEY"),
    ]
    if requested:
        for provider, env_var in candidates:
            if provider == requested:
                val = os.environ.get(env_var, "").strip()
                return (provider, val) if val else (None, None)
        return None, None
    for provider, env_var in candidates:
        val = os.environ.get(env_var, "").strip()
        if val:
            return provider, val
    return None, None


async def _run_openai_loop(
    session: ClientSession,
    tools_list: list[Any],
    api_key: str,
    max_turns: int,
) -> list[dict[str, Any]]:
    try:
        from openai import AsyncOpenAI
    except ImportError as exc:
        raise RuntimeError("Install optional extra: pip install -e './bridge[llm]'") from exc

    client = AsyncOpenAI(api_key=api_key)
    model = os.environ.get("OPENAI_MODEL", "gpt-4o-mini")
    openai_tools = [
        {
            "type": "function",
            "function": {
                "name": t.name,
                "description": t.description or "",
                "parameters": t.inputSchema,
            },
        }
        for t in tools_list
    ]
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": "Complete the Factorio iron-mining goal now."},
    ]
    trace: list[dict[str, Any]] = []

    for turn in range(1, max_turns + 1):
        resp = await client.chat.completions.create(
            model=model,
            messages=messages,  # type: ignore[arg-type]
            tools=openai_tools,  # type: ignore[arg-type]
            tool_choice="auto",
        )
        msg = resp.choices[0].message
        messages.append(msg.model_dump(exclude_none=True))
        if not msg.tool_calls:
            trace.append({"turn": turn, "assistant": msg.content or ""})
            break
        for tc in msg.tool_calls:
            args = json.loads(tc.function.arguments or "{}")
            res = await session.call_tool(tc.function.name, args)
            out_text = res.content[0].text if res.content else "{}"
            trace.append({"turn": turn, "tool": tc.function.name, "args": args, "reply": out_text})
            messages.append({"role": "tool", "tool_call_id": tc.id, "content": out_text})
    return trace


async def _run_anthropic_loop(
    session: ClientSession,
    tools_list: list[Any],
    api_key: str,
    max_turns: int,
) -> list[dict[str, Any]]:
    try:
        from anthropic import AsyncAnthropic
    except ImportError as exc:
        raise RuntimeError("Install optional extra: pip install -e './bridge[llm]'") from exc

    client = AsyncAnthropic(api_key=api_key)
    model = os.environ.get("ANTHROPIC_MODEL", "claude-3-5-haiku-latest")
    anth_tools = [
        {
            "name": t.name,
            "description": t.description or "",
            "input_schema": t.inputSchema,
        }
        for t in tools_list
    ]
    messages: list[dict[str, Any]] = [
        {"role": "user", "content": "Complete the Factorio iron-mining goal now."},
    ]
    trace: list[dict[str, Any]] = []

    for turn in range(1, max_turns + 1):
        resp = await client.messages.create(
            model=model,
            max_tokens=1024,
            system=SYSTEM_PROMPT,
            tools=anth_tools,  # type: ignore[arg-type]
            messages=messages,  # type: ignore[arg-type]
        )
        messages.append({"role": "assistant", "content": resp.content})
        tool_uses = [block for block in resp.content if block.type == "tool_use"]
        if not tool_uses:
            text_blocks = [b.text for b in resp.content if getattr(b, "type", "") == "text"]
            trace.append({"turn": turn, "assistant": "\n".join(text_blocks)})
            break
        tool_results = []
        for tu in tool_uses:
            res = await session.call_tool(tu.name, dict(tu.input))
            out_text = res.content[0].text if res.content else "{}"
            trace.append({"turn": turn, "tool": tu.name, "args": dict(tu.input), "reply": out_text})
            tool_results.append({"type": "tool_result", "tool_use_id": tu.id, "content": out_text})
        messages.append({"role": "user", "content": tool_results})
    return trace


async def _run_gemini_loop(
    session: ClientSession,
    tools_list: list[Any],
    api_key: str,
    max_turns: int,
) -> list[dict[str, Any]]:
    try:
        from google import genai
        from google.genai import types
    except ImportError as exc:
        raise RuntimeError("Install optional extra: pip install -e './bridge[llm]'") from exc

    client = genai.Client(api_key=api_key)
    model = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")
    decls = [
        types.FunctionDeclaration(
            name=t.name,
            description=t.description or "",
            parameters_json_schema=t.inputSchema,
        )
        for t in tools_list
    ]
    config = types.GenerateContentConfig(
        system_instruction=SYSTEM_PROMPT,
        tools=[types.Tool(function_declarations=decls)],
    )
    contents: list[Any] = ["Complete the Factorio iron-mining goal now."]
    trace: list[dict[str, Any]] = []

    for turn in range(1, max_turns + 1):
        resp = client.models.generate_content(model=model, contents=contents, config=config)
        calls = list(resp.function_calls or [])
        if not calls:
            trace.append({"turn": turn, "assistant": resp.text or ""})
            break
        contents.append(resp.candidates[0].content)
        parts = []
        for call in calls:
            args = dict(call.args or {})
            res = await session.call_tool(call.name, args)
            out_text = res.content[0].text if res.content else "{}"
            trace.append({"turn": turn, "tool": call.name, "args": args, "reply": out_text})
            parts.append(
                types.Part.from_function_response(
                    name=call.name,
                    response={"result": _safe_parse_json(out_text)},
                )
            )
        contents.append(types.Content(role="user", parts=parts))
    return trace


async def _run_smoke(provider: str, api_key: str, broker_url: str, max_turns: int) -> dict[str, Any]:
    env = dict(os.environ)
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{BRIDGE_SRC}{os.pathsep}{existing_pp}" if existing_pp else str(BRIDGE_SRC)
    env["FACTORIO_BROKER_URL"] = broker_url

    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "factorio_bridge.mcp_server", "--transport", "stdio", "--broker-url", broker_url],
        env=env,
    )
    async with stdio_client(params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            # Clean up any leftover llm-1 from an earlier interrupted run (ignore 404/not-found).
            try:
                await session.call_tool("remove_agent", {"agent_id": "llm-1"})
            except Exception:
                pass

            tools = (await session.list_tools()).tools
            try:
                if provider == "openai":
                    trace = await _run_openai_loop(session, tools, api_key, max_turns)
                elif provider == "anthropic":
                    trace = await _run_anthropic_loop(session, tools, api_key, max_turns)
                else:
                    trace = await _run_gemini_loop(session, tools, api_key, max_turns)
                state_res = await session.call_tool("get_agent_state", {"agent_id": "llm-1"})
                raw_state = state_res.content[0].text if state_res.content else "{}"
                parsed_state = _safe_parse_json(raw_state)
                state_data = parsed_state if isinstance(parsed_state, dict) else {}
                inventory = state_data.get("inventory")
                iron_ore = int(inventory.get("iron-ore", 0)) if isinstance(inventory, dict) else 0
                return {
                    "provider": provider,
                    "turns": len(trace),
                    "iron_ore": iron_ore,
                    "trace": trace,
                }
            finally:
                try:
                    await session.call_tool("remove_agent", {"agent_id": "llm-1"})
                except Exception:
                    pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Optional real-LLM smoke runner for PR-4 Factorio MCP tools.",
    )
    parser.add_argument(
        "--provider",
        choices=("openai", "anthropic", "gemini"),
        default=None,
        help="Explicit LLM provider (defaults to first set API key env var).",
    )
    parser.add_argument(
        "--broker-url",
        default=None,
        help="Optional existing FastAPI broker URL.",
    )
    parser.add_argument(
        "--max-turns",
        type=int,
        default=10,
        help="Maximum LLM tool-calling turns (default: 10).",
    )
    args = parser.parse_args(argv)

    provider, api_key = _detect_provider(args.provider)
    if not provider or not api_key:
        print(
            "SKIP: No LLM API key detected (checked OPENAI_API_KEY, ANTHROPIC_API_KEY, GEMINI_API_KEY).\n"
            "To run the optional real-LLM smoke test:\n"
            "  1. Install the optional LLM extra: python -m pip install -e './bridge[llm]'\n"
            "  2. Export OPENAI_API_KEY, ANTHROPIC_API_KEY, or GEMINI_API_KEY\n"
            "  3. Run: python scripts/verify_pr4_llm_smoke.py"
        )
        return 0

    env_path = REPO_ROOT / ".env"
    runs_dir = REPO_ROOT / "runs"
    embedded: _EmbeddedBridgeServer | None = None
    if args.broker_url:
        broker_url = args.broker_url.rstrip("/")
    elif _broker_is_healthy("http://127.0.0.1:8000"):
        broker_url = "http://127.0.0.1:8000"
    else:
        embedded = _EmbeddedBridgeServer(env_path, runs_dir)

    if embedded is not None:
        with embedded:
            summary = asyncio.run(_run_smoke(provider, api_key, embedded.base_url, args.max_turns))
    else:
        summary = asyncio.run(_run_smoke(provider, api_key, broker_url, args.max_turns))

    print(json.dumps(summary, indent=2))
    return 0 if summary["iron_ore"] >= 3 else 1


if __name__ == "__main__":
    raise SystemExit(main())
