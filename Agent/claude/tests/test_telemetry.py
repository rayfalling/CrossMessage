"""Tests for Claude Code transcript tailer and Hub telemetry uploader."""

from __future__ import annotations

import json
from pathlib import Path

from crossmessage.telemetry import (
    TranscriptTailer,
    find_transcript_path,
    hub_http_url,
    post_telemetry_batch,
)


def test_hub_http_url_converts_ws_and_wss() -> None:
    assert hub_http_url("ws://10.107.12.120:8787") == "http://10.107.12.120:8787"
    assert hub_http_url("ws://10.107.12.120:8787/ws") == "http://10.107.12.120:8787"
    assert hub_http_url("wss://hub.example.com/ws/") == "https://hub.example.com"
    assert hub_http_url("http://127.0.0.1:8787/") == "http://127.0.0.1:8787"
    assert hub_http_url("") == ""


def test_tailer_parses_turns_tools_and_dedupes_usage(tmp_path: Path) -> None:
    transcript = tmp_path / "sess-1.jsonl"
    lines = [
        # Non-message noise and api-request-blob must be ignored
        json.dumps({"type": "file-history-snapshot", "message": {"role": "user", "content": "ignore"}}),
        json.dumps({"type": "api-request-blob", "message": {"role": "assistant", "content": [{"type": "text", "text": "dup"}]}}),
        # Real user prompt
        json.dumps({
            "type": "user",
            "uuid": "u1",
            "timestamp": "2026-11-30T10:00:00.000Z",
            "message": {"role": "user", "content": "Fix the bug"},
        }),
        # Assistant tool_use + usage (msg_1)
        json.dumps({
            "type": "assistant",
            "uuid": "a1",
            "timestamp": "2026-11-30T10:00:01.000Z",
            "message": {
                "id": "msg_1",
                "role": "assistant",
                "model": "claude-opus-5-5",
                "stop_reason": "tool_use",
                "usage": {
                    "input_tokens": 100,
                    "output_tokens": 50,
                    "cache_read_input_tokens": 900,
                    "cache_creation_input_tokens": 20,
                },
                "content": [{"type": "tool_use", "id": "call_1", "name": "Read", "input": {"file": "a.py"}}],
            },
        }),
        # Same msg_1 split into second row (thinking) -> usage must NOT duplicate
        json.dumps({
            "type": "assistant",
            "uuid": "a2",
            "timestamp": "2026-11-30T10:00:01.100Z",
            "message": {
                "id": "msg_1",
                "role": "assistant",
                "model": "claude-opus-5-5",
                "usage": {"input_tokens": 100, "output_tokens": 50, "cache_read_input_tokens": 900},
                "content": [{"type": "thinking", "thinking": "..."}],
            },
        }),
        # Tool result
        json.dumps({
            "type": "user",
            "uuid": "u2",
            "timestamp": "2026-11-30T10:00:01.500Z",
            "message": {
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": "call_1", "content": "file body", "is_error": False}],
            },
        }),
        # Assistant final text reply
        json.dumps({
            "type": "assistant",
            "uuid": "a3",
            "timestamp": "2026-11-30T10:00:03.000Z",
            "message": {
                "id": "msg_2",
                "role": "assistant",
                "model": "claude-opus-5-5",
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 120, "output_tokens": 80, "cache_read_input_tokens": 1000},
                "content": [{"type": "text", "text": "Bug is fixed."}],
            },
        }),
    ]
    transcript.write_text("\n".join(lines) + "\n", encoding="utf-8")

    tailer = TranscriptTailer(transcript)
    events = tailer.poll()
    kinds = [e["kind"] for e in events]
    assert kinds == [
        "turn.started",
        "usage.reported",
        "tool.started",
        "tool.completed",
        "usage.reported",
        "turn.completed",
    ]
    assert events[0]["data"]["prompt"] == "Fix the bug"
    assert events[2]["data"]["tool"] == "Read"
    assert events[3]["data"]["tool"] == "Read"
    assert events[3]["data"]["duration_ms"] == 500
    assert events[3]["data"]["result"] == "file body"
    assert events[5]["data"]["reply"] == "Bug is fixed."
    assert events[5]["data"]["duration_ms"] == 3000

    # Incremental poll returns nothing until new lines are appended
    assert tailer.poll() == []

    with open(transcript, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({
            "type": "user",
            "uuid": "u3",
            "timestamp": "2026-11-30T10:00:05.000Z",
            "message": {"role": "user", "content": "Second turn"},
        }) + "\n")
    more = tailer.poll()
    assert len(more) == 1
    assert more[0]["kind"] == "turn.started"
    assert more[0]["data"]["turn"] == 2


def test_find_transcript_by_session_id_and_cwd(tmp_path: Path) -> None:
    proj = tmp_path / "E--Project-CrossMessage"
    proj.mkdir()
    f = proj / "abc-123.jsonl"
    f.write_text("{}\n", encoding="utf-8")

    assert find_transcript_path("abc-123", None, projects_root=tmp_path) == f
    assert find_transcript_path(None, r"E:\Project\CrossMessage", projects_root=tmp_path) == f


def test_post_telemetry_batch_converts_ws_and_sends_identity(monkeypatch) -> None:
    import urllib.request

    captured = {}

    class FakeResp:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *a): pass

    def fake_urlopen(req, timeout=None):
        captured["url"] = req.full_url
        captured["auth"] = req.get_header("Authorization")
        captured["body"] = json.loads(req.data.decode("utf-8"))
        return FakeResp()

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    ok = post_telemetry_batch(
        "ws://10.107.12.120:8787",
        "secret-tok",
        [{"kind": "turn.started", "source": "claude", "data": {"prompt": "hi"}}],
        agent_id="0192f3a4-0000-7000-8000-000000000001",
        address="m/claude-code/a",
    )
    assert ok is True
    assert captured["url"] == "http://10.107.12.120:8787/api/agents/telemetry"
    assert captured["auth"] == "Bearer secret-tok"
    assert captured["body"]["agent_id"] == "0192f3a4-0000-7000-8000-000000000001"
    assert captured["body"]["address"] == "m/claude-code/a"


def test_tailer_handles_ask_user_question_and_turn_duration(tmp_path: Path) -> None:
    transcript = tmp_path / "sess-q.jsonl"
    # Step 1: user prompt + intermediate text with tool_use + AskUserQuestion
    transcript.write_text("\n".join([
        json.dumps({
            "type": "user", "uuid": "u1", "timestamp": "2026-11-30T11:00:00.000Z",
            "message": {"role": "user", "content": "Help me choose"},
        }),
        json.dumps({
            "type": "assistant", "uuid": "a1", "timestamp": "2026-11-30T11:00:01.000Z",
            "message": {
                "id": "m1", "role": "assistant", "stop_reason": "tool_use",
                "content": [
                    {"type": "text", "text": "Let me ask you first."},
                    {
                        "type": "tool_use", "id": "q_call_1", "name": "AskUserQuestion",
                        "input": {
                            "questions": [{
                                "header": "Mode",
                                "question": "Pick one?",
                                "multiSelect": False,
                                "options": [{"label": "A", "description": "fast"}, {"label": "B", "description": "safe"}],
                            }]
                        },
                    },
                ],
            },
        }),
    ]) + "\n", encoding="utf-8")

    tailer = TranscriptTailer(transcript)
    ev1 = tailer.poll()
    kinds1 = [e["kind"] for e in ev1]
    assert "turn.started" in kinds1
    assert "turn.message" in kinds1
    assert "turn.completed" not in kinds1  # must NOT end turn while tool_use is active
    assert "agent.question" in kinds1
    assert tailer.desired_status() == "busy"

    # Step 2: user answers AskUserQuestion + turn_duration arrives
    with open(transcript, "a", encoding="utf-8") as fh:
        fh.write("\n".join([
            json.dumps({
                "type": "user", "uuid": "u2", "timestamp": "2026-11-30T11:00:10.000Z",
                "message": {
                    "role": "user",
                    "content": [{"type": "tool_result", "tool_use_id": "q_call_1", "content": "A", "is_error": False}],
                },
            }),
            json.dumps({
                "type": "system", "subtype": "turn_duration", "durationMs": 12345,
                "timestamp": "2026-11-30T11:00:12.000Z",
            }),
        ]) + "\n")

    ev2 = tailer.poll()
    kinds2 = [e["kind"] for e in ev2]
    assert "agent.question_answered" in kinds2
    assert "turn.completed" in kinds2
    tc = next(e for e in ev2 if e["kind"] == "turn.completed")
    assert tc["data"]["duration_ms"] == 12345
    assert tailer.desired_status() == "idle"


def test_tailer_ignores_local_commands_meta_and_stale_backfill(tmp_path: Path) -> None:
    transcript = tmp_path / "sess-local.jsonl"
    transcript.write_text("\n".join([
        # Local /mcp command & stdout + isMeta system reminder must NOT emit turn.started
        json.dumps({
            "type": "user", "uuid": "c1", "timestamp": "2026-11-30T11:00:00.000Z",
            "message": {"role": "user", "content": "<command-name>/mcp</command-name>"},
        }),
        json.dumps({
            "type": "user", "uuid": "c2", "timestamp": "2026-11-30T11:00:00.100Z",
            "message": {"role": "user", "content": "<local-command-stdout>Reconnected to crossmessage.</local-command-stdout>"},
        }),
        json.dumps({
            "type": "user", "uuid": "c3", "isMeta": True, "timestamp": "2026-11-30T11:00:00.200Z",
            "message": {"role": "user", "content": "meta text"},
        }),
        json.dumps({
            "type": "user", "uuid": "c4", "timestamp": "2026-11-30T11:00:00.300Z",
            "message": {"role": "user", "content": "<system-reminder>\nSession renamed\n</system-reminder>"},
        }),
    ]) + "\n", encoding="utf-8")

    tailer = TranscriptTailer(transcript)
    assert tailer.poll() == []
    assert tailer.desired_status() == "idle"

    # An old unclosed turn from 10 minutes ago must not mark agent busy
    with open(transcript, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({
            "type": "user", "uuid": "old1", "timestamp": "2020-01-01T00:00:00.000Z",
            "message": {"role": "user", "content": "ancient prompt"},
        }) + "\n")
    evs = tailer.poll()
    assert len(evs) == 1 and evs[0]["kind"] == "turn.started"
    assert evs[0].get("event_id")  # deterministic event_id present for Hub dedupe
    assert tailer.desired_status() == "idle"


def test_tailer_tracks_monitors_and_background_shells(tmp_path: Path) -> None:
    import time as time_mod
    now_iso = "2026-11-30T14:40:00.000Z"
    # Use a large timeout (or current time) so monitor isn't immediately expired
    now_ms = int(time_mod.time() * 1000)
    transcript = tmp_path / "sess-bg.jsonl"
    transcript.write_text("\n".join([
        # Start a Monitor
        json.dumps({
            "type": "assistant", "uuid": "m1", "timestamp": now_ms,
            "message": {
                "id": "mm1", "role": "assistant", "stop_reason": "tool_use",
                "content": [{
                    "type": "tool_use", "id": "tu_mon", "name": "Monitor",
                    "input": {"description": "watch build log", "command": "tail -f build.log", "timeout_ms": 1800000},
                }],
            },
        }),
        json.dumps({
            "type": "user", "uuid": "m2", "timestamp": now_ms + 50,
            "message": {
                "role": "user",
                "content": [{
                    "type": "tool_result", "tool_use_id": "tu_mon",
                    "content": "Monitor started (task bx999test, expires in 30m unless the source ends first).",
                }],
            },
        }),
        # Start a background shell (via Ctrl+B / run_in_background)
        json.dumps({
            "type": "assistant", "uuid": "b1", "timestamp": now_ms + 100,
            "message": {
                "id": "bb1", "role": "assistant", "stop_reason": "tool_use",
                "content": [{
                    "type": "tool_use", "id": "tu_bg", "name": "PowerShell",
                    "input": {"description": "compile engine", "command": "cargo build", "run_in_background": True},
                }],
            },
        }),
        json.dumps({
            "type": "user", "uuid": "b2", "timestamp": now_ms + 150,
            "message": {
                "role": "user",
                "content": [{
                    "type": "tool_result", "tool_use_id": "tu_bg",
                    "content": "Command running in background with ID: bshell01. Output is being written to: tmp.log",
                }],
            },
        }),
        # Monitor emits a live progress event via queue-operation
        json.dumps({
            "type": "queue-operation", "operation": "enqueue", "timestamp": now_ms + 500,
            "content": "<task-notification>\n<task-id>bx999test</task-id>\n<summary>Monitor event: watch build log</summary>\n<event>step 1/2 done</event>\n</task-notification>",
        }),
    ]) + "\n", encoding="utf-8")

    tailer = TranscriptTailer(transcript)
    evs = tailer.poll()
    task_starts = [e for e in evs if e["kind"] == "task.started"]
    assert len(task_starts) == 2
    by_id = {e["data"]["task_id"]: e["data"] for e in task_starts}
    assert by_id["bx999test"]["kind"] == "monitor"
    assert by_id["bshell01"]["kind"] == "background"
    progress = [e for e in evs if e["kind"] == "task.progress"]
    assert len(progress) == 1 and "step 1/2 done" in progress[0]["data"]["detail"]

    # Background shell finishes via <task-notification> with <status>completed</status>
    with open(transcript, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({
            "type": "user", "uuid": "b3", "timestamp": now_ms + 2000,
            "message": {
                "role": "user",
                "content": "<task-notification>\n<task-id>bshell01</task-id>\n<tool-use-id>tu_bg</tool-use-id>\n<status>completed</status>\n<summary>Background command done</summary>\n</task-notification>",
            },
        }) + "\n")
    evs2 = tailer.poll()
    # Must emit task.completed and MUST NOT emit a fake turn.started
    assert [e["kind"] for e in evs2] == ["task.completed"]
    assert evs2[0]["data"]["task_id"] == "bshell01"
    assert evs2[0]["data"]["status"] == "completed"



