"""PR-4 live end-to-end MCP stdio verification & overhead benchmark against Docker Factorio 2.1.28."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import pathlib
import socket
import statistics
import sys
import threading
import time
from typing import Any

import httpx
import uvicorn
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BRIDGE_SRC = REPO_ROOT / "bridge" / "src"
if str(BRIDGE_SRC) not in sys.path:
    sys.path.insert(0, str(BRIDGE_SRC))

from factorio_bridge.actions import ACTION_REGISTRY  # noqa: E402
from factorio_bridge.app import create_app  # noqa: E402
from factorio_bridge.broker import FactorioBroker, RunLogger  # noqa: E402
from factorio_bridge.mcp_server import ADMIN_TOOL_NAMES, FACTORIO_GUIDE_URI  # noqa: E402
from factorio_bridge.rcon_client import PriorityRconClient, load_rcon_config  # noqa: E402


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return ordered[idx]


class _EmbeddedBridgeServer:
    """Starts a real local FastAPI broker if none is already listening."""

    def __init__(self, rcon_env_path: pathlib.Path, runs_dir: pathlib.Path) -> None:
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        rcon = PriorityRconClient(load_rcon_config(rcon_env_path))
        logger = RunLogger(runs_dir)
        self.broker = FactorioBroker(rcon, logger, poll_interval_s=0.5)
        self.app = create_app(self.broker, start_poller=True)
        config = uvicorn.Config(self.app, host="127.0.0.1", port=self.port, log_level="warning")
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def __enter__(self) -> _EmbeddedBridgeServer:
        self._thread.start()
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(f"{self.base_url}/api/health", timeout=1.0)
                if resp.status_code == 200 and resp.json().get("rcon_ok"):
                    return self
            except httpx.HTTPError:
                pass
            time.sleep(0.2)
        raise RuntimeError(f"Embedded FastAPI broker failed to connect to Factorio on {self.base_url}")

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=10.0)


def _broker_is_healthy(url: str) -> bool:
    try:
        resp = httpx.get(f"{url.rstrip('/')}/api/health", timeout=1.5)
        return resp.status_code == 200 and bool(resp.json().get("rcon_ok"))
    except httpx.HTTPError:
        return False


async def _call_mcp_tool(
    session: ClientSession,
    name: str,
    arguments: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], int, float]:
    t0 = time.perf_counter()
    res = await session.call_tool(name, arguments or {})
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    text = res.content[0].text if res.content else "{}"
    return json.loads(text), len(text.encode("utf-8")), elapsed_ms


async def _find_iron_patch_via_mcp(
    session: ClientSession,
    reply_sizes: list[int],
) -> dict[str, Any]:
    centers: tuple[tuple[float | None, float | None], ...] = (
        (None, None),
        (48.0, 0.0),
        (-48.0, 0.0),
        (0.0, 48.0),
        (0.0, -48.0),
    )
    for cx, cy in centers:
        args: dict[str, Any] = {"resource": "iron-ore", "radius": 64.0, "limit": 10}
        if cx is not None and cy is not None:
            args["x"] = cx
            args["y"] = cy
        data, sz, _ = await _call_mcp_tool(session, "scan_resources", args)
        reply_sizes.append(sz)
        if not data.get("ok"):
            raise RuntimeError(f"scan_resources failed: {data}")
        patches = data.get("data", {}).get("patches", [])
        if patches:
            return patches[0]
    raise RuntimeError("No iron-ore patch found within bounded scan centers")


async def _run_verification(broker_url: str, *, pairs: int = 12) -> dict[str, Any]:
    env = dict(os.environ)
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = (
        f"{BRIDGE_SRC}{os.pathsep}{existing_pp}" if existing_pp else str(BRIDGE_SRC)
    )
    env["FACTORIO_BROKER_URL"] = broker_url

    server_params = StdioServerParameters(
        command=sys.executable,
        args=[
            "-m",
            "factorio_bridge.mcp_server",
            "--transport",
            "stdio",
            "--broker-url",
            broker_url,
        ],
        env=env,
    )

    reply_sizes: list[int] = []
    overhead_samples_ms: list[float] = []
    mcp_latencies_ms: list[float] = []
    direct_latencies_ms: list[float] = []

    async with httpx.AsyncClient(base_url=broker_url, timeout=30.0) as http:
        # Clean up any leftover mcp-1 from prior runs
        existing_agents = {a["id"] for a in (await http.get("/api/agents")).json()}
        if "mcp-1" in existing_agents:
            await http.delete("/api/agents/mcp-1")

        async with stdio_client(server_params) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()

                # 1. Verify resource factorio://guide is listed & readable
                resources = await session.list_resources()
                resource_uris = [str(r.uri) for r in resources.resources]
                assert FACTORIO_GUIDE_URI in resource_uris, f"Missing {FACTORIO_GUIDE_URI}: {resource_uris}"
                guide_res = await session.read_resource(FACTORIO_GUIDE_URI)
                guide_text = guide_res.contents[0].text
                assert "+X" in guide_text and "+Y" in guide_text and "acknowledge_directive" in guide_text

                # 2. Verify gameplay-only toolset (all 19 registry tools, 0 admin tools)
                tools_res = await session.list_tools()
                tool_names = {t.name for t in tools_res.tools}
                missing_actions = sorted(set(ACTION_REGISTRY) - tool_names)
                assert not missing_actions, f"Missing ACTION_REGISTRY MCP tools: {missing_actions}"
                leaked_admin = sorted(ADMIN_TOOL_NAMES & tool_names)
                assert not leaked_admin, f"Admin tools leaked by default: {leaked_admin}"

                # 3. Spawn mcp-1 (auto-binds session agent_id)
                spawn_data, sz, _ = await _call_mcp_tool(
                    session,
                    "spawn_agent",
                    {"agent_id": "mcp-1", "starter_kit": "freeplay", "role": "miner"},
                )
                reply_sizes.append(sz)
                assert spawn_data.get("ok") is True, f"spawn_agent failed: {spawn_data}"
                assert spawn_data.get("bound_as_default") is True

                try:
                    # 4. Scan clustered iron-ore patch
                    iron_patch = await _find_iron_patch_via_mcp(session, reply_sizes)
                    target = iron_patch["nearest_tile"]

                    # 5. Walk within resource reach (omitting agent_id to verify session binding)
                    move_data, sz, _ = await _call_mcp_tool(
                        session,
                        "move_to",
                        {
                            "x": float(target["x"]),
                            "y": float(target["y"]),
                            "radius": 1.5,
                            "timeout_s": 30.0,
                        },
                    )
                    reply_sizes.append(sz)
                    assert move_data.get("ok") is True, f"move_to failed: {move_data}"

                    # 6. Mine >= 5 iron-ore over real mining time
                    mine_data, sz, _ = await _call_mcp_tool(
                        session,
                        "mine_nearest",
                        {"resource": "iron-ore", "count": 5, "radius": 10.0, "timeout_s": 30.0},
                    )
                    reply_sizes.append(sz)
                    assert mine_data.get("ok") is True, f"mine_nearest failed: {mine_data}"

                    state_data, sz, _ = await _call_mcp_tool(session, "get_agent_state", {})
                    reply_sizes.append(sz)
                    assert state_data.get("ok") is True
                    iron_ore_count = int(state_data.get("inventory", {}).get("iron-ore", 0))
                    assert iron_ore_count >= 5, f"Expected >= 5 iron-ore, got {iron_ore_count}"

                    # 7. Queue operator directive via HTTP -> discover & acknowledge via MCP
                    dir_resp = await http.post(
                        "/api/agents/mcp-1/directive",
                        json={"text": "Prioritize copper smelting next", "pause": False},
                    )
                    assert dir_resp.status_code == 201, f"Failed to queue directive: {dir_resp.text}"
                    directive_id = dir_resp.json()["directive_id"]

                    pending_data, sz, _ = await _call_mcp_tool(session, "get_pending_directives", {})
                    reply_sizes.append(sz)
                    pending_ids = [d["directive_id"] for d in pending_data.get("pending_directives", [])]
                    assert directive_id in pending_ids, f"Directive {directive_id} not surfaced: {pending_data}"

                    ack_data, sz, _ = await _call_mcp_tool(
                        session,
                        "acknowledge_directive",
                        {
                            "directive_id": directive_id,
                            "status": "acknowledged",
                            "note": "Iron mined; switching to copper.",
                        },
                    )
                    reply_sizes.append(sz)
                    assert ack_data.get("ok") is True and ack_data.get("status") == "acknowledged"

                    after_pending, sz, _ = await _call_mcp_tool(session, "get_pending_directives", {})
                    reply_sizes.append(sz)
                    assert after_pending.get("pending_directives") == []

                    # Warm up one call before paired overhead timing
                    await _call_mcp_tool(session, "get_telemetry_summary", {"fresh": False})
                    await http.get("/api/telemetry", params={"fresh": "false"})

                    # 8. Measure paired MCP vs direct broker HTTP overhead across >= 10 pairs
                    paired_ops = [
                        ("get_telemetry_summary", {"fresh": False}, "GET", "/api/telemetry", {"fresh": "false"}, None),
                        ("get_agent_state", {}, "GET", "/api/agents/mcp-1/state", None, None),
                        ("get_recipes", {"search": "iron", "limit": 10}, "POST", "/api/agents/mcp-1/actions/get_recipes", None, {"search": "iron", "limit": 10}),
                    ]
                    for idx in range(pairs):
                        tool_name, tool_args, method, path, query, body = paired_ops[idx % len(paired_ops)]
                        mcp_reply, sz, mcp_ms = await _call_mcp_tool(session, tool_name, tool_args)
                        reply_sizes.append(sz)
                        assert mcp_reply.get("ok") is True

                        t0 = time.perf_counter()
                        direct_resp = await http.request(method, path, params=query, json=body)
                        direct_ms = (time.perf_counter() - t0) * 1000.0
                        assert direct_resp.status_code == 200

                        mcp_latencies_ms.append(mcp_ms)
                        direct_latencies_ms.append(direct_ms)
                        overhead_samples_ms.append(mcp_ms - direct_ms)
                finally:
                    rem_data, sz, _ = await _call_mcp_tool(session, "remove_agent", {})
                    reply_sizes.append(sz)
                    assert rem_data.get("ok") is True

    median_bytes = float(statistics.median(reply_sizes))
    max_bytes = max(reply_sizes)
    p95_overhead_ms = round(_percentile(overhead_samples_ms, 95.0), 2)
    median_overhead_ms = round(statistics.median(overhead_samples_ms), 2)
    median_mcp_ms = round(statistics.median(mcp_latencies_ms), 2)
    median_direct_ms = round(statistics.median(direct_latencies_ms), 2)

    passed = (
        iron_ore_count >= 5
        and median_bytes < 2048.0
        and p95_overhead_ms <= 50.0
    )

    return {
        "passed": passed,
        "broker_url": broker_url,
        "tool_count": len(tool_names),
        "admin_tools_exposed": leaked_admin,
        "guide_uri": FACTORIO_GUIDE_URI,
        "guide_bytes": len(guide_text.encode("utf-8")),
        "iron_ore_mined": iron_ore_count,
        "directive_acknowledged": True,
        "reply_samples": len(reply_sizes),
        "median_reply_bytes": round(median_bytes, 1),
        "max_reply_bytes": max_bytes,
        "paired_samples": len(overhead_samples_ms),
        "median_mcp_ms": median_mcp_ms,
        "median_direct_ms": median_direct_ms,
        "median_overhead_ms": median_overhead_ms,
        "p95_overhead_ms": p95_overhead_ms,
        "gates": {
            "iron_ore_ge_5": iron_ore_count >= 5,
            "median_reply_lt_2048_bytes": median_bytes < 2048.0,
            "p95_overhead_le_50_ms": p95_overhead_ms <= 50.0,
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Live end-to-end PR-4 MCP stdio verifier and overhead benchmark.",
    )
    parser.add_argument(
        "--broker-url",
        default=None,
        help="Optional existing FastAPI broker URL (if omitted, uses http://127.0.0.1:8000 if healthy or boots an embedded broker).",
    )
    parser.add_argument(
        "--pairs",
        type=int,
        default=12,
        help="Number of paired MCP-vs-HTTP overhead measurements (default: 12).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print structured JSON summary.",
    )
    args = parser.parse_args(argv)

    env_path = REPO_ROOT / ".env"
    runs_dir = REPO_ROOT / "runs"

    embedded: _EmbeddedBridgeServer | None = None
    if args.broker_url:
        broker_url = args.broker_url.rstrip("/")
        if not _broker_is_healthy(broker_url):
            raise SystemExit(f"Broker at {broker_url} is not healthy (rcon_ok=false).")
    elif _broker_is_healthy("http://127.0.0.1:8000"):
        broker_url = "http://127.0.0.1:8000"
    else:
        embedded = _EmbeddedBridgeServer(env_path, runs_dir)

    try:
        if embedded is not None:
            with embedded:
                report = asyncio.run(_run_verification(embedded.base_url, pairs=args.pairs))
        else:
            report = asyncio.run(_run_verification(broker_url, pairs=args.pairs))
    except Exception as exc:
        if args.json:
            print(json.dumps({"passed": False, "error": str(exc)}, indent=2))
        else:
            print(f"FAIL: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        status = "PASS" if report["passed"] else "FAIL"
        print(f"PR-4 MCP live verification: {status}")
        print(f"  Tools registered (gameplay-only): {report['tool_count']} (admin exposed: {len(report['admin_tools_exposed'])})")
        print(f"  Resource {report['guide_uri']}: {report['guide_bytes']} bytes")
        print(f"  Iron ore mined by mcp-1: {report['iron_ore_mined']} (>= 5)")
        print(f"  Directive discovered & acknowledged: {report['directive_acknowledged']}")
        print(
            f"  MCP reply size: median={report['median_reply_bytes']} B, "
            f"max={report['max_reply_bytes']} B (gate < 2048 B)"
        )
        print(
            f"  MCP wrapper overhead ({report['paired_samples']} pairs): "
            f"median={report['median_overhead_ms']} ms, p95={report['p95_overhead_ms']} ms "
            f"(mcp_med={report['median_mcp_ms']} ms vs direct_med={report['median_direct_ms']} ms; gate <= 50 ms)"
        )

    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
