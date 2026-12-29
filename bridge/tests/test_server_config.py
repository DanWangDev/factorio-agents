"""PR-1 unit tests for Factorio server configs and stdlib RCON framing."""

from __future__ import annotations

import asyncio
import json
import pathlib
import struct
import sys
from collections.abc import Callable

import pytest
import yaml

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import probe_rcon  # noqa: E402


@pytest.mark.unit
def test_docker_compose_invariants() -> None:
    compose_path = REPO_ROOT / "docker-compose.yml"
    compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))

    assert "services" in compose and "factorio" in compose["services"]
    service = compose["services"]["factorio"]

    assert service["platform"] == "linux/amd64"
    assert service["image"] == "factoriotools/factorio:${FACTORIO_VERSION:-2.1.28}"
    assert service["entrypoint"] == ["sh", "/repo/server/entrypoint.sh"]

    ports = service["ports"]
    assert any(p.startswith("127.0.0.1:") and p.endswith(":27015/tcp") for p in ports)
    assert "34197:34197/udp" in ports

    env_list = service["environment"]
    assert "DLC_SPACE_AGE=false" in env_list
    assert any(entry.startswith("RCON_PASSWORD=") for entry in env_list)

    volumes = service["volumes"]
    assert "factorio_data:/factorio" in volumes
    assert "./server:/repo/server:ro" in volumes
    assert "./mod:/repo/mod:ro" in volumes
    for mount in volumes:
        if mount.startswith("./"):
            assert ":/factorio" not in mount

    assert "volumes" in compose and "factorio_data" in compose["volumes"]


@pytest.mark.unit
def test_entrypoint_script_invariants() -> None:
    entrypoint_path = REPO_ROOT / "server" / "entrypoint.sh"
    raw = entrypoint_path.read_bytes()

    assert b"\r" not in raw, "server/entrypoint.sh must use LF line endings only"
    text = raw.decode("utf-8")
    lines = text.splitlines()

    assert lines[0] == "#!/bin/sh"
    assert "set -eu" in lines
    assert "RCON_PASSWORD" in text
    assert "printf '%s' \"$RCON_PASSWORD\" > /factorio/config/rconpw" in text
    assert "cp /repo/server/config/server-settings.json /factorio/config/server-settings.json" in text
    assert "cp /repo/server/config/map-gen-settings.json /factorio/config/map-gen-settings.json" in text
    assert "cp /repo/server/mods/mod-list.json /factorio/mods/mod-list.json" in text
    assert "/repo/mod/agent_bridge" in text
    assert lines[-1] == 'exec /docker-entrypoint.sh "$@"'


@pytest.mark.unit
def test_mod_list_disables_dlc_mods() -> None:
    mod_list_path = REPO_ROOT / "server" / "mods" / "mod-list.json"
    data = json.loads(mod_list_path.read_text(encoding="utf-8"))

    by_name = {entry["name"]: entry["enabled"] for entry in data["mods"]}
    assert by_name["base"] is True
    assert by_name["agent_bridge"] is True
    assert by_name["elevated-rails"] is False
    assert by_name["quality"] is False
    assert by_name["space-age"] is False


@pytest.mark.unit
def test_agent_bridge_mod_manifest_and_lua_syntax() -> None:
    mod_dir = REPO_ROOT / "mod" / "agent_bridge"
    info = json.loads((mod_dir / "info.json").read_text(encoding="utf-8"))
    assert info["name"] == "agent_bridge"
    assert info["version"] == "0.1.0"
    assert info["factorio_version"] == "2.1"
    assert "base >= 2.1" in info["dependencies"]

    for lua_name in ("control.lua", "overlay.lua", "telemetry.lua"):
        raw = (mod_dir / lua_name).read_bytes()
        assert b"\r" not in raw, f"{lua_name} must use LF line endings only"
        assert len(raw) > 100


@pytest.mark.unit
def test_server_settings_invariants() -> None:
    settings_path = REPO_ROOT / "server" / "config" / "server-settings.json"
    settings = json.loads(settings_path.read_text(encoding="utf-8"))

    assert settings["auto_pause"] is False
    assert settings["require_user_verification"] is False
    assert settings["visibility"] == {"public": False, "lan": True}
    assert settings["name"] == "Factorio Agent Local Server"
    assert settings["max_players"] == 8
    assert settings["autosave_interval"] == 10
    assert settings["autosave_slots"] == 3


@pytest.mark.unit
def test_map_gen_settings_invariants() -> None:
    map_gen_path = REPO_ROOT / "server" / "config" / "map-gen-settings.json"
    map_gen = json.loads(map_gen_path.read_text(encoding="utf-8"))

    assert map_gen["seed"] == 424242
    assert map_gen["peaceful_mode"] is True


@pytest.mark.unit
def test_repo_hygiene_files() -> None:
    gitattributes = (REPO_ROOT / ".gitattributes").read_text(encoding="utf-8")
    assert "eol=lf" in gitattributes

    gitignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    for expected in (
        ".env",
        "runs/",
        "server/saves/",
        "__pycache__/",
        ".venv/",
        ".pytest_cache/",
        "dashboard/node_modules/",
        "dashboard/dist/",
    ):
        assert expected in gitignore

    env_example = probe_rcon.parse_env_file(REPO_ROOT / ".env.example")
    assert env_example["FACTORIO_VERSION"] == "2.1.28"
    assert env_example["RCON_HOST"] == "127.0.0.1"
    assert env_example["RCON_PORT"] == "27025"
    assert env_example["BRIDGE_PORT"] == "8000"
    assert env_example["DASHBOARD_ORIGIN"] == "http://localhost:5173"
    assert env_example["RCON_PASSWORD"]

    assert (REPO_ROOT / "mod" / ".gitkeep").is_file()


@pytest.mark.unit
def test_parse_env_file_strips_crlf_and_quotes(tmp_path: pathlib.Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_bytes(
        b"# comment\r\n"
        b'RCON_PASSWORD="secret-pass"\r\n'
        b"RCON_HOST='127.0.0.1'\n"
        b"export RCON_PORT=27015\r\n"
    )
    parsed = probe_rcon.parse_env_file(env_file)
    assert parsed == {
        "RCON_PASSWORD": "secret-pass",
        "RCON_HOST": "127.0.0.1",
        "RCON_PORT": "27015",
    }


@pytest.mark.unit
def test_check_active_mods_predicate() -> None:
    assert probe_rcon.check_active_mods({"base": "2.1.28"}) == []
    assert probe_rcon.check_active_mods({"base": "2.1.28", "agent_bridge": "0.1.0"}) == []
    assert probe_rcon.check_active_mods({"base": "2.1.28", "space-age": "2.1.28"})
    assert probe_rcon.check_active_mods({"quality": "2.1.28"})


@pytest.mark.unit
def test_dev_merge_dashboard_origins_preserves_existing_and_adds_custom_port() -> None:
    import dev as dev_cli

    merged = dev_cli._merge_dashboard_origins("http://localhost:5173, http://example.test:3000", 5180)
    assert merged == (
        "http://localhost:5173,http://example.test:3000,"
        "http://127.0.0.1:5180,http://localhost:5180"
    )
    deduped = dev_cli._merge_dashboard_origins("http://127.0.0.1:5173", 5173)
    assert deduped == "http://127.0.0.1:5173,http://localhost:5173"


async def _read_raw_frame(reader: asyncio.StreamReader) -> tuple[int, int, str]:
    header = await reader.readexactly(4)
    (size,) = struct.unpack("<i", header)
    payload = await reader.readexactly(size)
    assert payload[-2:] == b"\x00\x00"
    req_id, pkt_type = struct.unpack("<ii", payload[:8])
    body = payload[8:-2].decode("utf-8")
    return req_id, pkt_type, body


async def _write_chunked(
    writer: asyncio.StreamWriter,
    data: bytes,
    chunk_sizes: tuple[int, ...],
) -> None:
    offset = 0
    idx = 0
    while offset < len(data):
        step = chunk_sizes[idx % len(chunk_sizes)]
        writer.write(data[offset : offset + step])
        await writer.drain()
        offset += step
        idx += 1
        await asyncio.sleep(0)


class _MockRconServer:
    def __init__(
        self,
        *,
        password: str = "test-pw",
        send_leading_type0_auth: bool = False,
        command_handler: Callable[[str, int], str | None] | None = None,
        response_chunk_sizes: tuple[int, ...] | None = None,
        stall_on_command: bool = False,
    ) -> None:
        self.password = password
        self.send_leading_type0_auth = send_leading_type0_auth
        self.command_handler = command_handler or (lambda cmd, count: f"echo:{cmd}")
        self.response_chunk_sizes = response_chunk_sizes
        self.stall_on_command = stall_on_command
        self.received_commands: list[tuple[int, int, str]] = []
        self.client_disconnected = asyncio.Event()
        self._server: asyncio.AbstractServer | None = None
        self.port = 0

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        command_count = 0
        try:
            req_id, pkt_type, body = await _read_raw_frame(reader)
            assert pkt_type == probe_rcon.SERVERDATA_AUTH
            if self.send_leading_type0_auth:
                writer.write(probe_rcon.pack_packet(req_id, probe_rcon.SERVERDATA_RESPONSE_VALUE, ""))
            if body == self.password:
                writer.write(probe_rcon.pack_packet(req_id, probe_rcon.SERVERDATA_AUTH_RESPONSE, ""))
                await writer.drain()
            else:
                writer.write(probe_rcon.pack_packet(-1, probe_rcon.SERVERDATA_AUTH_RESPONSE, ""))
                await writer.drain()
                return

            while True:
                cmd_id, cmd_type, cmd_body = await _read_raw_frame(reader)
                self.received_commands.append((cmd_id, cmd_type, cmd_body))
                command_count += 1
                if self.stall_on_command:
                    partial = probe_rcon.pack_packet(
                        cmd_id, probe_rcon.SERVERDATA_RESPONSE_VALUE, "partial-response-body"
                    )
                    writer.write(partial[:12])
                    await writer.drain()
                    await reader.read(1)
                    return

                reply = self.command_handler(cmd_body, command_count)
                if reply is None:
                    return
                frame = probe_rcon.pack_packet(cmd_id, probe_rcon.SERVERDATA_RESPONSE_VALUE, reply)
                if self.response_chunk_sizes:
                    await _write_chunked(writer, frame, self.response_chunk_sizes)
                else:
                    writer.write(frame)
                    await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            self.client_disconnected.set()
            writer.close()
            await writer.wait_closed()

    async def __aenter__(self) -> _MockRconServer:
        self._server = await asyncio.start_server(self._handle_client, "127.0.0.1", 0)
        sock = self._server.sockets[0]
        self.port = int(sock.getsockname()[1])
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()


@pytest.mark.unit
def test_rcon_reassembles_large_packet_without_empty_sentinel() -> None:
    large_body = "X" * 12_345

    async def _run() -> None:
        async with _MockRconServer(
            send_leading_type0_auth=False,
            command_handler=lambda _cmd, _n: large_body,
            response_chunk_sizes=(7, 53, 512, 1024, 19),
        ) as server:
            config = probe_rcon.RconConfig("127.0.0.1", server.port, "test-pw", timeout_s=2.0)
            async with probe_rcon.AsyncRconClient(config) as client:
                reply = await client.command("/sc rcon.print('big')")
                assert reply == large_body
                assert len(server.received_commands) == 1
                assert server.received_commands[0][2] == "/sc rcon.print('big')"

    asyncio.run(_run())


@pytest.mark.unit
@pytest.mark.parametrize("leading_type0", [False, True])
def test_rcon_auth_accepts_single_type2_and_leading_type0(leading_type0: bool) -> None:
    async def _run() -> None:
        async with _MockRconServer(
            send_leading_type0_auth=leading_type0,
            command_handler=lambda _cmd, _n: "42",
        ) as server:
            config = probe_rcon.RconConfig("127.0.0.1", server.port, "test-pw", timeout_s=2.0)
            async with probe_rcon.AsyncRconClient(config) as client:
                assert await client.command("/sc rcon.print(game.tick)") == "42"

    asyncio.run(_run())


@pytest.mark.unit
def test_rcon_auth_failure_raises_auth_error_and_closes_socket() -> None:
    async def _run() -> None:
        async with _MockRconServer(password="correct-pw") as server:
            config = probe_rcon.RconConfig("127.0.0.1", server.port, "wrong-pw", timeout_s=2.0)
            client = probe_rcon.AsyncRconClient(config)
            with pytest.raises(probe_rcon.RconAuthError):
                await client.connect()
            assert not client.is_connected

    asyncio.run(_run())


@pytest.mark.unit
def test_rcon_retries_first_sc_achievement_warning_once() -> None:
    def _handler(_cmd: str, count: int) -> str:
        if count == 1:
            return (
                "Warning: Executing Lua commands will disable achievements. "
                "Please run the command again to proceed."
            )
        return '{"base":"2.1.28"}'

    async def _run() -> None:
        async with _MockRconServer(command_handler=_handler) as server:
            config = probe_rcon.RconConfig("127.0.0.1", server.port, "test-pw", timeout_s=2.0)
            async with probe_rcon.AsyncRconClient(config) as client:
                mods, retried = await probe_rcon.query_active_mods(client)
                assert mods == {"base": "2.1.28"}
                assert retried is True
                assert len(server.received_commands) == 2

    asyncio.run(_run())


@pytest.mark.unit
def test_rcon_timeout_closes_socket_immediately() -> None:
    async def _run() -> None:
        async with _MockRconServer(stall_on_command=True) as server:
            config = probe_rcon.RconConfig("127.0.0.1", server.port, "test-pw", timeout_s=0.15)
            client = probe_rcon.AsyncRconClient(config)
            await client.connect()
            with pytest.raises(TimeoutError):
                await client.command("/sc rcon.print(game.tick)")
            assert not client.is_connected
            await asyncio.wait_for(server.client_disconnected.wait(), timeout=1.0)
            with pytest.raises(probe_rcon.RconError):
                await client.command("/sc rcon.print(game.tick)")

    asyncio.run(_run())
