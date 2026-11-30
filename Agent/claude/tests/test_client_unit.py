"""Unit tests for client liveness and handshake validation."""

from __future__ import annotations

import asyncio
import time
from contextlib import suppress

import pytest

from crossmessage.client import HubClient, check_welcome
from crossmessage.protocol import (
    PROTOCOL_VERSION,
    PROTOCOL_VERSION_V2,
    CrossMessageError,
    Identity,
    decode_frame,
)


class FakeWS:
    def __init__(self) -> None:
        self.sent: list[str | bytes] = []
        self.closed = False

    async def send(self, payload: str | bytes) -> None:
        self.sent.append(payload)

    async def close(self) -> None:
        self.closed = True


def _client(**kwargs) -> HubClient:
    return HubClient(
        "ws://127.0.0.1:1",
        "test-token",
        Identity("m", "claude-code", "agent"),
        **kwargs,
    )


async def test_pong_watchdog_closes_half_open_connection() -> None:
    client = _client(ping_interval=0.02, pong_timeout=0.05)
    client._last_pong_monotonic = time.monotonic() - 1.0
    ws = FakeWS()

    await asyncio.wait_for(client._ping_loop(ws), timeout=1.0)

    assert ws.closed is True


async def test_pong_watchdog_keeps_healthy_connection_open() -> None:
    client = _client(ping_interval=0.01, pong_timeout=1.0)
    ws = FakeWS()
    task = asyncio.create_task(client._ping_loop(ws))
    try:
        await asyncio.sleep(0.1)
        assert ws.closed is False
        assert ws.sent  # application pings are being sent
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


async def test_pong_frame_refreshes_watchdog_clock() -> None:
    client = _client(ping_interval=0.01, pong_timeout=1.0)
    stale = time.monotonic() - 5.0
    client._last_pong_monotonic = stale

    await client._dispatch({"t": "pong", "ts": 123})

    assert client._last_pong_ts == 123
    assert client._last_pong_monotonic > stale


def test_check_welcome_rejects_wrong_protocol() -> None:
    with pytest.raises(CrossMessageError) as info:
        check_welcome({"protocol": 1, "codec": "json", "agent_id": "id"})
    assert info.value.code == "protocol_mismatch"


def test_check_welcome_rejects_bad_codec_and_missing_id() -> None:
    with pytest.raises(CrossMessageError) as info:
        check_welcome({"protocol": 2, "codec": "protobuf", "agent_id": "id"})
    assert info.value.code == "unsupported_codec"

    with pytest.raises(CrossMessageError) as info:
        check_welcome({"protocol": 2, "codec": "json"})
    assert info.value.code == "invalid_frame"


def test_check_welcome_accepts_v1_json() -> None:
    assert (
        check_welcome(
            {"protocol": 1, "codec": "json", "agent_id": "id"},
            expected_protocol=PROTOCOL_VERSION,
            allow_msgpack=False,
        )
        == "json"
    )


def test_check_welcome_accepts_v2_msgpack() -> None:
    assert (
        check_welcome(
            {"protocol": 2, "codec": "msgpack", "agent_id": "id"},
            expected_protocol=2,
            allow_msgpack=True,
        )
        == "msgpack"
    )


async def test_ping_uses_the_negotiated_msgpack_codec() -> None:
    client = _client(protocol=PROTOCOL_VERSION_V2, ping_interval=0.01)
    client._codec = "msgpack"
    ws = FakeWS()

    task = asyncio.create_task(client._ping_loop(ws))
    try:
        await asyncio.sleep(0.05)
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    assert ws.sent
    # Every ping must be a binary MessagePack frame, not a JSON text frame.
    assert all(isinstance(payload, (bytes, bytearray)) for payload in ws.sent)
    frame = decode_frame(ws.sent[0], "msgpack")
    assert frame["t"] == "ping"


def test_welcome_adopts_role_features_and_session_secret() -> None:
    client = _client(protocol=PROTOCOL_VERSION_V2, requested_role="member")
    agent_id = client._apply_welcome(
        {
            "protocol": 2,
            "codec": "msgpack",
            "agent_id": "0192f3a4-1111-7abc-8def-0123456789ab",
            "role": "leader",
            "features": ["wake", "send_result"],
            "session_secret": "proof-1",
            "agents": [],
            "pending": 2,
        }
    )

    assert agent_id == "0192f3a4-1111-7abc-8def-0123456789ab"
    # A locally requested member caps the Hub's leader role.
    assert client.role == "member"
    assert client.features == ["wake", "send_result"]
    assert client.session_secret == "proof-1"
    assert client.pending_count == 2


def test_v1_welcome_defaults_to_leader() -> None:
    client = _client(protocol=PROTOCOL_VERSION)
    client._apply_welcome(
        {"protocol": 1, "codec": "json", "agent_id": "id", "agents": [], "pending": 0}
    )
    assert client.role == "leader"


def test_http_auth_uses_the_same_token_as_the_websocket() -> None:
    client = HubClient(
        "ws://127.0.0.1:1",
        "cm2-role-token",
        Identity("m", "claude-code", "agent"),
        protocol=PROTOCOL_VERSION_V2,
    )
    assert client._auth_headers() == {
        "Authorization": "Bearer cm2-role-token"
    }

    missing = HubClient(
        "ws://127.0.0.1:1",
        "",
        Identity("m", "claude-code", "agent"),
        protocol=PROTOCOL_VERSION_V2,
    )
    with pytest.raises(CrossMessageError) as info:
        missing._auth_headers()
    assert info.value.code == "unauthorized"


async def test_send_timeout_is_unknown_not_sent() -> None:
    client = _client(
        protocol=PROTOCOL_VERSION_V2,
        send_result_timeout=0.05,
    )
    ws = FakeWS()
    client._ws = ws
    client._connected.set()
    client._role = "leader"
    try:
        with pytest.raises(CrossMessageError) as info:
            await client.send("broadcast", "hello")
    finally:
        client._connected.clear()
        client._ws = None

    assert info.value.code == "unknown"
    assert ws.sent


async def test_member_role_cannot_create_or_wake() -> None:
    client = _client(protocol=PROTOCOL_VERSION_V2)
    client._role = "member"

    with pytest.raises(CrossMessageError) as info:
        await client.create(
            machine="m", harness="claude-code", cwd="/work", prompt="hi"
        )
    assert info.value.code == "not_leader"

    with pytest.raises(CrossMessageError) as info:
        await client.wake("id:0192f3a4-1111-7abc-8def-0123456789ab")
    assert info.value.code == "not_leader"


def test_v1_cannot_rename_lookup_or_use_leader_tools() -> None:
    client = _client(protocol=PROTOCOL_VERSION)
    client._role = "leader"

    with pytest.raises(CrossMessageError) as info:
        asyncio.run(client.rename("builder-2"))
    assert info.value.code == "not_supported"

    with pytest.raises(CrossMessageError) as info:
        asyncio.run(client.lookup("builder"))
    assert info.value.code == "not_supported"

    with pytest.raises(CrossMessageError) as info:
        asyncio.run(client.wake("id:0192f3a4-1111-7abc-8def-0123456789ab"))
    assert info.value.code == "not_leader"


async def test_resolve_agent_id_supports_all_target_forms() -> None:
    target = "0192f3a4-1111-7abc-8def-0123456789ab"
    client = _client(protocol=PROTOCOL_VERSION_V2)
    client._role = "leader"
    calls: list[dict[str, object]] = []

    async def fake_lookup(name: str, **kwargs: object) -> dict[str, object]:
        calls.append({"name": name, **kwargs})
        return {"matches": [{"id": target, "address": "m/claude-code/x"}]}

    client.lookup = fake_lookup  # type: ignore[method-assign]

    assert await client.resolve_agent_id(f"id:{target}") == target
    assert await client.resolve_agent_id(target) == target
    assert await client.resolve_agent_id("m/claude-code/x") == target
    assert await client.resolve_agent_id("x") == target
    assert calls[-2]["machine"] == "m"
    assert calls[-2]["harness"] == "claude-code"
    assert calls[-1]["name"] == "x"

    async def ambiguous(name: str, **kwargs: object) -> dict[str, object]:
        return {
            "matches": [
                {"id": target, "address": "m/claude-code/x"},
                {"id": "0192f3a4-2222-7abc-8def-0123456789ab", "address": "m2/claude-code/x"},
            ]
        }

    client.lookup = ambiguous  # type: ignore[method-assign]
    with pytest.raises(CrossMessageError) as info:
        await client.resolve_agent_id("x")
    assert info.value.code == "ambiguous_host"


async def test_fatal_handshake_error_stops_reconnecting() -> None:
    client = _client(protocol=PROTOCOL_VERSION_V2)
    attempts = 0

    async def fail_once() -> None:
        nonlocal attempts
        attempts += 1
        raise CrossMessageError("kicked", "kicked by the operator")

    client._connect_once = fail_once  # type: ignore[method-assign]
    await asyncio.wait_for(client._supervise(), timeout=1.0)
    assert attempts == 1
    assert client.whoami()["fatal"] == "kicked"


def test_headless_state_path_survives_token_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CM_SESSION_SECRET", "proxy-issued-secret")
    identity = Identity("m", "claude-code", "job")

    first = HubClient("ws://127.0.0.1:1", "token-a", identity, protocol=PROTOCOL_VERSION_V2)
    second = HubClient("ws://127.0.0.1:1", "token-b", identity, protocol=PROTOCOL_VERSION_V2)

    assert first._state_path is not None
    assert first._state_path == second._state_path
