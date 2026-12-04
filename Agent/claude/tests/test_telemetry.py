"""Tests for Claude transcript telemetry, subagent lifecycle, and /clear session rotation."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from crossmessage.client import HubClient
from crossmessage.protocol import Identity, build_hello
from crossmessage.telemetry import (
    TranscriptTailer,
    _encode_claude_project_dir,
    find_transcript_path,
    telemetry_poller,
)


def _write_jsonl(path: Path, records: list[dict]) -> None:
    with open(path, "a", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def test_teammate_spawned_stays_running_until_shutdown_or_taskstop(tmp_path: Path) -> None:
    transcript = tmp_path / "sess.jsonl"
    _write_jsonl(
        transcript,
        [
            {
                "type": "assistant",
                "uuid": "u-start",
                "timestamp": "2026-12-01T05:00:00.000Z",
                "message": {
                    "id": "m-1",
                    "role": "assistant",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "call_tm_1",
                            "name": "Agent",
                            "input": {
                                "name": "rev-build-conan",
                                "subagent_type": "Explore",
                                "description": "Audit build files",
                            },
                        }
                    ],
                },
            },
            {
                "type": "user",
                "uuid": "u-res",
                "timestamp": "2026-12-01T05:00:01.000Z",
                "toolUseResult": {
                    "status": "teammate_spawned",
                    "agentId": "arev-build-conan-ed024dc590fc067d",
                    "agent_id": "arev-build-conan-ed024dc590fc067d",
                    "name": "rev-build-conan",
                },
                "message": {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "call_tm_1",
                            "content": [
                                {
                                    "type": "text",
                                    "text": (
                                        "Spawned successfully.\n"
                                        "agent_id: arev-build-conan-ed024dc590fc067d\n"
                                        "name: rev-build-conan\n"
                                        "The agent is now running and will receive instructions via mailbox."
                                    ),
                                }
                            ],
                        }
                    ],
                },
            },
        ],
    )

    tailer = TranscriptTailer(transcript, initial_tail_bytes=0)
    events = tailer.poll()
    started = [e for e in events if e["kind"] == "subagent.started"]
    completed = [e for e in events if e["kind"] == "subagent.completed"]
    assert len(started) == 1
    assert started[0]["data"]["child_session"] == "call_tm_1"
    assert completed == []

    # Stopping by teammate name completes the exact same child_session.
    _write_jsonl(
        transcript,
        [
            {
                "type": "assistant",
                "uuid": "u-stop",
                "timestamp": "2026-12-01T05:00:10.000Z",
                "message": {
                    "id": "m-2",
                    "role": "assistant",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "call_stop_1",
                            "name": "TaskStop",
                            "input": {"task_id": "rev-build-conan"},
                        }
                    ],
                },
            }
        ],
    )
    events2 = tailer.poll()
    completed2 = [e for e in events2 if e["kind"] == "subagent.completed"]
    assert len(completed2) == 1
    assert completed2[0]["data"]["child_session"] == "call_tm_1"
    assert completed2[0]["data"]["status"] == "stopped"


def test_async_agent_notification_matches_started_child_session(tmp_path: Path) -> None:
    transcript = tmp_path / "sess.jsonl"
    _write_jsonl(
        transcript,
        [
            {
                "type": "assistant",
                "uuid": "a1",
                "timestamp": "2026-12-01T05:00:00.000Z",
                "message": {
                    "id": "m1",
                    "role": "assistant",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "toolu_01Wp3vsm1iA3t9rC97FGgKeY",
                            "name": "Agent",
                            "input": {
                                "subagent_type": "Explore",
                                "description": "Scan removed std APIs",
                            },
                        }
                    ],
                },
            },
            {
                "type": "user",
                "uuid": "u1",
                "timestamp": "2026-12-01T05:00:01.000Z",
                "toolUseResult": {
                    "isAsync": True,
                    "status": "async_launched",
                    "agentId": "ae83bce9da9ca5c1f",
                },
                "message": {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "toolu_01Wp3vsm1iA3t9rC97FGgKeY",
                            "content": "Async agent launched successfully.\nagentId: ae83bce9da9ca5c1f",
                        }
                    ],
                },
            },
        ],
    )
    tailer = TranscriptTailer(transcript, initial_tail_bytes=0)
    ev1 = tailer.poll()
    assert any(
        e["kind"] == "subagent.started"
        and e["data"]["child_session"] == "toolu_01Wp3vsm1iA3t9rC97FGgKeY"
        for e in ev1
    )
    assert not any(e["kind"] == "subagent.completed" for e in ev1)

    _write_jsonl(
        transcript,
        [
            {
                "type": "queue-operation",
                "operation": "enqueue",
                "timestamp": "2026-12-01T05:01:00.000Z",
                "content": (
                    "<task-notification>\n"
                    "<task-id>ae83bce9da9ca5c1f</task-id>\n"
                    "<tool-use-id>toolu_01Wp3vsm1iA3t9rC97FGgKeY</tool-use-id>\n"
                    "<status>completed</status>\n"
                    "<summary>Done scanning</summary>\n"
                    "</task-notification>"
                ),
            }
        ],
    )
    ev2 = tailer.poll()
    done = [e for e in ev2 if e["kind"] == "subagent.completed"]
    assert len(done) == 1
    assert done[0]["data"]["child_session"] == "toolu_01Wp3vsm1iA3t9rC97FGgKeY"
    assert done[0]["data"]["agent_id"] == "ae83bce9da9ca5c1f"
    assert done[0]["data"]["status"] == "completed"


def test_build_hello_includes_replace_session_proof() -> None:
    ident = Identity(machine="SIH-D-3623", harness="claude-code", name="MessiahMain")
    frame = build_hello(
        "tok",
        ident,
        session="sess-new",
        replace_session=True,
        previous_session="sess-old",
        previous_session_secret="cms_old",
    )
    assert frame["replace_session"] is True
    assert frame["previous_session"] == "sess-old"
    assert frame["previous_session_secret"] == "cms_old"
    assert frame["agent"]["name"] == "MessiahMain"
    assert frame["agent"]["session"] == "sess-new"
    assert "id" not in frame["agent"]


@pytest.mark.asyncio
async def test_rotate_session_inherits_name_and_marks_replace(tmp_path: Path) -> None:
    ident = Identity(machine="SIH-D-3623", harness="claude-code", name="MessiahMain")
    client = HubClient(
        "ws://127.0.0.1:8787",
        "tok",
        ident,
        session="sess-old",
        session_secret="cms_old",
        state_path=tmp_path / "state.json",
    )
    client._agent_id = "01a22c90-bca6-772f-803c-691f1593eac1"
    client._closing = True  # avoid spawning real websocket loop

    await client.rotate_session("sess-new")

    assert client.identity.name == "MessiahMain"
    assert client.agent_id is None
    assert client.session_id == "sess-new"
    assert client._replace_session is True
    assert client._previous_session == "sess-old"
    assert client._previous_session_secret == "cms_old"


@pytest.mark.asyncio
async def test_telemetry_poller_rotates_on_live_session_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "projects" / "work"
    proj.mkdir(parents=True)
    old_t = proj / "sess-old.jsonl"
    new_t = proj / "sess-new.jsonl"
    _write_jsonl(
        old_t,
        [
            {
                "type": "user",
                "uuid": "old-u1",
                "timestamp": "2026-12-01T05:00:00.000Z",
                "message": {"role": "user", "content": "old prompt"},
            }
        ],
    )
    _write_jsonl(
        new_t,
        [
            {
                "type": "user",
                "uuid": "new-u1",
                "timestamp": "2026-12-01T05:05:00.000Z",
                "message": {"role": "user", "content": "after clear"},
            }
        ],
    )

    live_state = {"sessionId": "sess-old"}
    rotated: list[str] = []
    posted: list[tuple[str | None, list[dict]]] = []

    class FakeClient:
        def __init__(self) -> None:
            self.connected = True
            self.connection_generation = 1
            self.agent_id = "agent-old"
            self.session_id = "sess-old"
            self._token = "tok"
            self.identity = Identity(machine="M1", harness="claude-code", name="MessiahMain", cwd=str(tmp_path))

        async def rotate_session(self, new_sid: str) -> None:
            rotated.append(new_sid)
            self.session_id = new_sid
            self.agent_id = "agent-new"
            self.connection_generation += 1

        async def set_status(self, status: str) -> None:
            pass

    client = FakeClient()
    runtime = SimpleNamespace(client=client, identity=client.identity, hub="ws://127.0.0.1:8787")

    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", "sess-old")
    monkeypatch.setattr("crossmessage.telemetry.read_live_claude_session", lambda env=None: dict(live_state))
    monkeypatch.setattr(
        "crossmessage.telemetry.find_transcript_path",
        lambda sid, cwd, started_at=None: proj / f"{sid}.jsonl" if sid else None,
    )

    def fake_post(hub, token, events, *, agent_id=None, address=None, timeout=3.0):
        posted.append((agent_id, list(events)))
        return True

    monkeypatch.setattr("crossmessage.telemetry.post_telemetry_batch", fake_post)

    task = asyncio.create_task(telemetry_poller(runtime, interval=0.05))
    try:
        await asyncio.sleep(0.15)
        live_state["sessionId"] = "sess-new"
        await asyncio.sleep(0.4)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert rotated == ["sess-new"]
    assert any(aid == "agent-old" and any(e["kind"] == "turn.started" for e in evs) for aid, evs in posted)
    assert any(
        aid == "agent-new"
        and any(e["kind"] == "turn.started" and e["data"]["prompt"] == "after clear" for e in evs)
        for aid, evs in posted
    )


@pytest.mark.asyncio
async def test_telemetry_poller_does_not_replay_old_transcript_after_rotation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """/clear before the new transcript exists must not fall back to the old file."""
    root = tmp_path / "projects"
    cwd = tmp_path / "work"
    cwd.mkdir()
    proj = root / _encode_claude_project_dir(str(cwd))
    proj.mkdir(parents=True)
    _write_jsonl(
        proj / "sess-old.jsonl",
        [
            {
                "type": "user",
                "uuid": "old-u1",
                "timestamp": "2026-12-01T05:00:00.000Z",
                "message": {"role": "user", "content": "old prompt"},
            }
        ],
    )

    live_state = {"sessionId": "sess-old"}
    posted: list[tuple[str | None, list[dict]]] = []

    class FakeClient:
        def __init__(self) -> None:
            self.connected = True
            self.connection_generation = 1
            self.agent_id = "agent-old"
            self.session_id = "sess-old"
            self._token = "tok"
            self.identity = Identity(machine="M1", harness="claude-code", name="Main", cwd=str(cwd))

        async def rotate_session(self, new_sid: str) -> None:
            self.session_id = new_sid
            self.agent_id = "agent-new"
            self.connection_generation += 1

        async def set_status(self, status: str) -> None:
            pass

    client = FakeClient()
    runtime = SimpleNamespace(client=client, identity=client.identity, hub="ws://127.0.0.1:8787")
    real_find = find_transcript_path

    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", "sess-old")
    monkeypatch.setattr("crossmessage.telemetry.read_live_claude_session", lambda env=None: dict(live_state))
    monkeypatch.setattr(
        "crossmessage.telemetry.find_transcript_path",
        lambda sid, cwd, started_at=None: real_find(sid, cwd, projects_root=root),
    )
    monkeypatch.setattr(
        "crossmessage.telemetry.post_telemetry_batch",
        lambda hub, token, events, *, agent_id=None, address=None, timeout=3.0: posted.append(
            (agent_id, list(events))
        )
        or True,
    )

    task = asyncio.create_task(telemetry_poller(runtime, interval=0.05))
    try:
        await asyncio.sleep(0.15)
        live_state["sessionId"] = "sess-new"  # new transcript not written yet
        await asyncio.sleep(0.4)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert not any(aid == "agent-new" for aid, _ in posted)


@pytest.mark.asyncio
async def test_rotation_proof_survives_restart(tmp_path: Path) -> None:
    ident = Identity(machine="M1", harness="claude-code", name="Main")
    state = tmp_path / "state.json"
    client = HubClient(
        "ws://127.0.0.1:8787", "tok", ident,
        session="sess-old", session_secret="cms_old", state_path=state,
    )
    client._closing = True
    await client.rotate_session("sess-new")

    restarted = HubClient("ws://127.0.0.1:8787", "tok", ident, session="sess-new", state_path=state)
    assert restarted._replace_session is True
    assert restarted._previous_session == "sess-old"
    assert restarted._previous_session_secret == "cms_old"


@pytest.mark.asyncio
async def test_stale_welcome_after_rotation_keeps_replace_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ident = Identity(machine="M1", harness="claude-code", name="Main")
    client = HubClient(
        "ws://127.0.0.1:8787", "tok", ident,
        session="sess-old", state_path=tmp_path / "state.json",
    )
    client._closing = True

    class FakeWs:
        async def send(self, data: str) -> None:
            pass

        async def close(self) -> None:
            pass

    async def fake_connect(*args, **kwargs):
        return FakeWs()

    async def fake_welcome(ws):
        # /clear lands while the old session's handshake is in flight.
        await client.rotate_session("sess-new")
        return {"agent_id": "01a22c90-bca6-772f-803c-691f1593eac1", "session_secret": "cms_old"}

    monkeypatch.setattr("crossmessage.client.websockets.connect", fake_connect)
    monkeypatch.setattr(client, "_await_welcome", fake_welcome)

    await client._connect_once()

    assert client.agent_id is None
    assert client.session_id == "sess-new"
    assert client._replace_session is True
    assert client._previous_session == "sess-old"
    assert client._previous_session_secret == "cms_old"
    assert client._reconnect_now is True


def test_model_switch_emits_model_changed(tmp_path: Path) -> None:
    path = tmp_path / "session.jsonl"
    models = ["claude-old", "claude-old", "<synthetic>", "claude-new", "claude-new"]
    path.write_text(
        "".join(
            json.dumps({
                "type": "assistant",
                "uuid": f"u{i}",
                "message": {"id": f"m{i}", "model": model, "content": [], "usage": {"input_tokens": 1}},
            }) + "\n"
            for i, model in enumerate(models)
        ),
        encoding="utf-8",
    )

    events = TranscriptTailer(path).poll()

    changes = [e["data"] for e in events if e["kind"] == "model.changed"]
    assert changes == [{"from": "claude-old", "to": "claude-new", "source": "claude"}]
    assert [e["data"]["model"] for e in events if e["kind"] == "usage.reported"] == models
