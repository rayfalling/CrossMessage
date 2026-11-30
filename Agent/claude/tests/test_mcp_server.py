"""Tests for MCP tool output and the spool-to-ack poller."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections import OrderedDict
from contextlib import suppress
from pathlib import Path

from crossmessage import mcp_server
from crossmessage.mcp_server import (
    Runtime,
    _ack_consumed,
    cm_create,
    cm_fetch_file,
    cm_inbox,
    cm_wake,
    configure_logging,
    spool_poller,
)
from crossmessage.protocol import UNTRUSTED_MESSAGE_PREFIX, Identity
from crossmessage.spool import Spool


def _envelope(text: str = "peer-payload") -> dict:
    return {
        "id": str(uuid.uuid4()),
        "seq": 3,
        "from": "m/claude-code/peer",
        "from_id": str(uuid.uuid4()),
        "to": {"kind": "agent", "id": str(uuid.uuid4())},
        "kind": "text",
        "thread_id": None,
        "reply_to": None,
        "sent_at": 1,
        "expires_at": None,
        "ack_required": True,
        "body": {"text": text},
    }


class FakeClient:
    connected = True
    connection_generation = 1

    def __init__(self) -> None:
        self.acks: list[tuple[list[str], list[dict]]] = []
        self.statuses: list[str] = []

    async def ack(self, ids=(), rooms=None) -> None:
        self.acks.append((list(ids), [dict(room) for room in (rooms or [])]))

    async def set_status(self, status: str) -> None:
        self.statuses.append(status)


def _runtime(spool: Spool) -> Runtime:
    return Runtime(
        identity=Identity("m", "claude-code", "agent"),
        hub="ws://127.0.0.1:1",
        spool=spool,
        known=OrderedDict(),
    )


async def test_cm_inbox_prefix_precedes_messages(monkeypatch, tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope("peer-payload-inbox")
    spool.write_pending(envelope)
    monkeypatch.setattr(mcp_server, "_runtime", _runtime(spool))

    output = await cm_inbox(peek="true")

    assert "untrusted" in output.lower()
    assert UNTRUSTED_MESSAGE_PREFIX in output
    assert output.index(UNTRUSTED_MESSAGE_PREFIX) < output.index("peer-payload-inbox")
    payload = json.loads(output)
    assert payload["notice"] == UNTRUSTED_MESSAGE_PREFIX
    assert payload["untrusted"] is True
    assert payload["messages"][0]["id"] == envelope["id"]
    # peek must not consume.
    assert spool.pending_count() == 1


async def test_cm_inbox_consume_carries_envelope(monkeypatch, tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope("consume-me")
    spool.write_pending(envelope)
    monkeypatch.setattr(mcp_server, "_runtime", _runtime(spool))

    await cm_inbox(peek="false")

    assert spool.pending_count() == 0
    stored = spool.read_consumed(envelope["id"])
    assert stored is not None
    assert stored["body"] == {"text": "consume-me"}


async def test_poller_uses_consumed_room_metadata_after_restart(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope("room-message")
    envelope["to"] = {"kind": "room", "name": "build"}
    envelope["seq"] = 9
    spool.write_pending(envelope)
    spool.consume([envelope["id"]])

    runtime = _runtime(spool)  # known is empty, simulating a fresh MCP process
    client = FakeClient()
    runtime.client = client
    task = asyncio.create_task(spool_poller(runtime, interval=0.01))
    try:
        for _ in range(200):
            if client.acks:
                break
            await asyncio.sleep(0.01)
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    assert client.acks
    assert client.acks[0] == ([], [{"name": "build", "seq": 9}])
    assert spool.consumed_ids() == []


async def test_legacy_empty_marker_acks_by_id(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    message_id = str(uuid.uuid4())
    (spool.consumed_dir / message_id).write_bytes(b"")

    runtime = _runtime(spool)
    client = FakeClient()
    await _ack_consumed(runtime, client, spool.consumed_ids())

    assert client.acks == [([message_id], [])]
    assert spool.consumed_ids() == []


class FakeDownloadClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Path]] = []

    async def download_file(self, file_id: str, out: Path) -> Path:
        self.calls.append((file_id, Path(out)))
        Path(out).write_text("new content", encoding="utf-8")
        return Path(out).resolve()


async def test_cm_inbox_default_is_read_only(monkeypatch, tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope("default-peek")
    spool.write_pending(envelope)
    monkeypatch.setattr(mcp_server, "_runtime", _runtime(spool))

    output = await cm_inbox()

    payload = json.loads(output)
    assert payload["peek"] is True
    assert spool.pending_count() == 1
    assert spool.consumed_ids() == []


async def test_cm_fetch_file_refuses_to_overwrite(monkeypatch, tmp_path: Path) -> None:
    runtime = _runtime(Spool(tmp_path / "spool"))
    client = FakeDownloadClient()
    runtime.client = client
    monkeypatch.setattr(mcp_server, "_runtime", runtime)

    existing = tmp_path / "existing.bin"
    existing.write_text("old content", encoding="utf-8")

    refused = await cm_fetch_file("a" * 64, str(existing))
    assert refused.startswith("error: already_exists:")
    assert existing.read_text(encoding="utf-8") == "old content"
    assert client.calls == []

    saved = await cm_fetch_file("a" * 64, str(existing), overwrite="true")
    assert Path(saved) == existing.resolve()
    assert client.calls and client.calls[0][1] == existing


async def test_room_ack_does_not_skip_pending_lower_seq(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")

    def room_envelope(seq: int) -> dict:
        envelope = _envelope(f"room-{seq}")
        envelope["to"] = {"kind": "room", "name": "build"}
        envelope["seq"] = seq
        return envelope

    pending_seq4 = room_envelope(4)
    spool.write_pending(pending_seq4)

    consumed: list[dict] = []
    for seq in (3, 5):
        envelope = room_envelope(seq)
        spool.write_pending(envelope)
        spool.consume([envelope["id"]])
        consumed.append(envelope)

    runtime = _runtime(spool)
    client = FakeClient()
    await _ack_consumed(runtime, client, spool.consumed_ids())

    # Seq 5 is blocked by the still-pending seq 4; only seq 3 is acked.
    assert client.acks == [([], [{"name": "build", "seq": 3}])]
    assert spool.consumed_ids() == [consumed[1]["id"]]

    spool.consume([pending_seq4["id"]])
    client.acks.clear()
    await _ack_consumed(runtime, client, spool.consumed_ids())

    assert client.acks == [([], [{"name": "build", "seq": 5}])]
    assert spool.consumed_ids() == []


def test_debug_logging_redacts_token(monkeypatch, capsys) -> None:
    monkeypatch.setenv("CM_LOG_LEVEL", "DEBUG")
    token = "very-secret-hub-token-1234567890"
    configure_logging()

    logging.getLogger("crossmessage.test").debug(
        'hello frame: {"t": "hello", "protocol": 1, "token": "%s"}', token
    )
    # websockets frame logging must be muted even at DEBUG.
    logging.getLogger("websockets.protocol").debug(
        'sending frame: {"t": "hello", "token": "%s"}', token
    )

    captured = capsys.readouterr().err
    assert token not in captured
    assert "<redacted>" in captured
    assert logging.getLogger("websockets").level >= logging.INFO


class FakeInbox:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.calls: list[str] = []

    def send(self, content: str) -> None:
        if self.fail:
            raise RuntimeError("simulated socket failure")
        self.calls.append(content)


async def test_record_message_pushes_and_consumes(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    runtime = _runtime(spool)
    inbox = FakeInbox()
    runtime.inbox = inbox
    envelope = _envelope("push-me")

    runtime.record_message(envelope)
    for _ in range(200):
        if spool.consumed_ids():
            break
        await asyncio.sleep(0.01)

    assert inbox.calls and "push-me" in inbox.calls[0]
    assert inbox.calls[0].startswith(UNTRUSTED_MESSAGE_PREFIX)
    assert spool.consumed_ids() == [envelope["id"]]
    assert spool.is_pending(envelope["id"]) is False
    assert spool.is_pushed(envelope["id"]) is False


async def test_failed_push_leaves_message_pending_for_the_hook(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    runtime = _runtime(spool)
    runtime.inbox = FakeInbox(fail=True)
    envelope = _envelope("fallback-me")

    runtime.record_message(envelope)
    while runtime.push_tasks:
        await asyncio.sleep(0.01)

    assert spool.is_pending(envelope["id"]) is True
    assert spool.is_consumed(envelope["id"]) is False
    assert spool.is_pushed(envelope["id"]) is False


async def test_record_message_does_not_push_an_already_consumed_replay(
    tmp_path: Path,
) -> None:
    spool = Spool(tmp_path / "spool")
    runtime = _runtime(spool)
    inbox = FakeInbox()
    runtime.inbox = inbox
    envelope = _envelope("already-seen")
    spool.write_pending(envelope)
    spool.consume([envelope["id"]])

    runtime.record_message(envelope)
    while runtime.push_tasks:
        await asyncio.sleep(0.01)

    assert inbox.calls == []
    assert spool.consumed_ids() == [envelope["id"]]


def test_runtime_describe_reports_push_mode(tmp_path: Path) -> None:
    runtime = _runtime(Spool(tmp_path / "spool"))
    runtime.push_mode = "hook"
    info = runtime.describe()
    assert info["push"] == {"mode": "hook", "socket": False}
    assert info["protocol"] == 2


class FakeLeaderClient:
    """Minimal client surface for the leader-only HTTP tools."""

    def __init__(self, role: str = "leader") -> None:
        self.role = role
        self.protocol = 2
        self.features = ["create", "wake"]
        self.created: list[dict] = []
        self.woken: list[str] = []

    async def create(self, **kwargs):
        self.created.append(kwargs)
        return {
            "launch_id": "0192f3a4-7777-7abc-8def-0123456789ab",
            "state": "accepted",
        }

    async def wake(self, address_or_id: str):
        self.woken.append(address_or_id)
        return {"launch_id": "0192f3a4-7777-7abc-8def-0123456789ab"}


async def test_cm_create_and_cm_wake_call_the_hub_for_a_leader(
    monkeypatch, tmp_path: Path
) -> None:
    runtime = _runtime(Spool(tmp_path / "spool"))
    client = FakeLeaderClient()
    runtime.client = client
    monkeypatch.setattr(mcp_server, "_runtime", runtime)

    created = await cm_create(
        "linux-01", "claude-code", "/srv/jobs/42", "review the patch", "build, ops"
    )
    payload = json.loads(created)
    assert payload["state"] == "accepted"
    assert client.created == [
        {
            "machine": "linux-01",
            "harness": "claude-code",
            "cwd": "/srv/jobs/42",
            "prompt": "review the patch",
            "rooms": ["build", "ops"],
        }
    ]

    woken = await cm_wake("linux-01/claude-code/job-42")
    assert json.loads(woken)["launch_id"]
    assert client.woken == ["linux-01/claude-code/job-42"]


async def test_cm_create_and_cm_wake_report_not_leader_for_members(
    monkeypatch, tmp_path: Path
) -> None:
    runtime = _runtime(Spool(tmp_path / "spool"))
    runtime.client = FakeLeaderClient(role="member")
    monkeypatch.setattr(mcp_server, "_runtime", runtime)

    created = await cm_create("m", "claude-code", "/work", "hi")
    assert created.startswith("error: not_leader:")

    woken = await cm_wake("id:0192f3a4-1111-7abc-8def-0123456789ab")
    assert woken.startswith("error: not_leader:")
