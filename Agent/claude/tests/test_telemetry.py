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
