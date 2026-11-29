"""Unit tests for client liveness and handshake validation."""

from __future__ import annotations

import asyncio
import time
from contextlib import suppress

import pytest

from crossmessage.client import HubClient, check_welcome
from crossmessage.protocol import CrossMessageError, Identity


class FakeWS:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.closed = False

    async def send(self, payload: str) -> None:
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
        check_welcome({"protocol": 2, "codec": "json", "agent_id": "id"})
    assert info.value.code == "protocol_mismatch"


def test_check_welcome_rejects_bad_codec_and_missing_id() -> None:
    with pytest.raises(CrossMessageError) as info:
        check_welcome({"protocol": 1, "codec": "msgpack", "agent_id": "id"})
    assert info.value.code == "unsupported_codec"

    with pytest.raises(CrossMessageError) as info:
        check_welcome({"protocol": 1, "codec": "json"})
    assert info.value.code == "invalid_frame"


def test_check_welcome_accepts_v1_json() -> None:
    assert check_welcome({"protocol": 1, "codec": "json", "agent_id": "id"}) == "json"


def test_check_welcome_accepts_v2_msgpack() -> None:
    assert (
        check_welcome(
            {"protocol": 2, "codec": "msgpack", "agent_id": "id"},
            expected_protocol=2,
            allow_msgpack=True,
        )
        == "msgpack"
    )
