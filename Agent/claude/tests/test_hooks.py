"""Tests for the UserPromptSubmit context builder."""

from __future__ import annotations

import io
import json
import sys
import uuid

from crossmessage import hooks
from crossmessage.hooks import build_context
from crossmessage.protocol import UNTRUSTED_MESSAGE_PREFIX
from crossmessage.spool import Spool


def _envelope(text: str) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "seq": 1,
        "from": "m/h/peer",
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


def test_context_starts_with_untrusted_prefix_before_messages() -> None:
    envelope = _envelope("peer-payload")
    context, consumed = build_context([(envelope["id"], envelope)])

    assert context.startswith(UNTRUSTED_MESSAGE_PREFIX)
    assert "untrusted" in context.lower()
    assert context.index(UNTRUSTED_MESSAGE_PREFIX) < context.index("peer-payload")
    assert consumed == [envelope["id"]]


def test_empty_context_has_no_prefix() -> None:
    context, consumed = build_context([])
    assert context == ""
    assert consumed == []


def test_only_included_messages_are_consumed() -> None:
    envelopes = [_envelope(f"msg-{index}") for index in range(3)]
    entries = [(envelope["id"], envelope) for envelope in envelopes]
    context, consumed = build_context(entries, max_messages=2)
    assert "msg-0" in context and "msg-1" in context
    assert "msg-2" not in context
    assert consumed == [entries[0][0], entries[1][0]]


def test_hook_main_emits_prefix_and_consumes(monkeypatch, tmp_path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope("peer-payload-hook")
    spool.write_pending(envelope)
    monkeypatch.setenv("CM_SPOOL_DIR", str(spool.root))
    monkeypatch.setenv("CM_MACHINE", "m")
    monkeypatch.setenv("CM_AGENT", "local")
    monkeypatch.setenv("CM_TOKEN", "dummy")
    monkeypatch.setattr(
        sys,
        "stdin",
        io.StringIO(
            json.dumps({"hook_event_name": "UserPromptSubmit", "cwd": str(tmp_path)})
        ),
    )
    output = io.StringIO()
    monkeypatch.setattr(sys, "stdout", output)

    assert hooks.main(["user-prompt-submit"]) == 0

    payload = json.loads(output.getvalue())
    context = payload["hookSpecificOutput"]["additionalContext"]
    assert context.startswith(UNTRUSTED_MESSAGE_PREFIX)
    assert context.index(UNTRUSTED_MESSAGE_PREFIX) < context.index("peer-payload-hook")
    assert spool.pending_count() == 0
    assert spool.read_consumed(envelope["id"]) is not None


def test_hook_skips_messages_owned_by_an_active_push(monkeypatch, tmp_path) -> None:
    spool = Spool(tmp_path / "spool")
    pushed = _envelope("pushed-payload")
    pending = _envelope("still-pending")
    spool.write_pending(pushed)
    spool.write_pending(pending)
    spool.mark_pushed(pushed["id"])
    monkeypatch.setenv("CM_SPOOL_DIR", str(spool.root))
    monkeypatch.setenv("CM_MACHINE", "m")
    monkeypatch.setenv("CM_AGENT", "local")
    monkeypatch.setenv("CM_TOKEN", "dummy")
    monkeypatch.setattr(
        sys,
        "stdin",
        io.StringIO(
            json.dumps({"hook_event_name": "UserPromptSubmit", "cwd": str(tmp_path)})
        ),
    )
    output = io.StringIO()
    monkeypatch.setattr(sys, "stdout", output)

    assert hooks.main(["user-prompt-submit"]) == 0

    context = json.loads(output.getvalue())["hookSpecificOutput"]["additionalContext"]
    assert "still-pending" in context
    assert "pushed-payload" not in context
    assert spool.is_pending(pushed["id"]) is True
    assert spool.is_pending(pending["id"]) is False

    # Once the push is abandoned, a later prompt delivers the message.
    spool.unmark_pushed(pushed["id"])
    output = io.StringIO()
    monkeypatch.setattr(sys, "stdout", output)
    monkeypatch.setattr(
        sys,
        "stdin",
        io.StringIO(
            json.dumps({"hook_event_name": "UserPromptSubmit", "cwd": str(tmp_path)})
        ),
    )
    assert hooks.main(["user-prompt-submit"]) == 0
    context = json.loads(output.getvalue())["hookSpecificOutput"]["additionalContext"]
    assert "pushed-payload" in context


def _run_pretool_use(monkeypatch, payload: dict) -> dict:
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(payload)))
    output = io.StringIO()
    monkeypatch.setattr(sys, "stdout", output)
    assert hooks.main([]) == 0
    raw = output.getvalue().strip()
    return json.loads(raw) if raw else {}


def test_pretool_use_denies_leader_tools_in_a_task_subagent(monkeypatch) -> None:
    for tool_name in (
        "mcp__crossmessage__cm_create",
        "mcp__crossmessage__cm_wake",
        "cm_create",
    ):
        payload = _run_pretool_use(
            monkeypatch,
            {
                "hook_event_name": "PreToolUse",
                "tool_name": tool_name,
                "agent_id": "agent-123",
                "agent_type": "general-purpose",
            },
        )
        decision = payload["hookSpecificOutput"]
        assert decision["hookEventName"] == "PreToolUse"
        assert decision["permissionDecision"] == "deny"
        assert "cm_create" in decision["permissionDecisionReason"]


def test_pretool_use_denies_for_the_subagent_shell_environment(monkeypatch) -> None:
    monkeypatch.setenv("CLAUDE_CODE_CHILD_SESSION", "1")
    payload = _run_pretool_use(
        monkeypatch,
        {
            "hook_event_name": "PreToolUse",
            "tool_name": "mcp__crossmessage__cm_wake",
        },
    )
    assert payload["hookSpecificOutput"]["permissionDecision"] == "deny"


def test_pretool_use_allows_the_main_session_and_other_tools(monkeypatch) -> None:
    # The test process itself may run inside a Task subagent (this repository's
    # agent workflow); a main session's hook environment does not carry it.
    monkeypatch.delenv("CLAUDE_CODE_CHILD_SESSION", raising=False)
    main = _run_pretool_use(
        monkeypatch,
        {
            "hook_event_name": "PreToolUse",
            "tool_name": "mcp__crossmessage__cm_create",
        },
    )
    assert main == {}

    non_leader = _run_pretool_use(
        monkeypatch,
        {
            "hook_event_name": "PreToolUse",
            "tool_name": "mcp__crossmessage__cm_send",
            "agent_id": "agent-123",
        },
    )
    assert non_leader == {}

    other_server = _run_pretool_use(
        monkeypatch,
        {
            "hook_event_name": "PreToolUse",
            "tool_name": "mcp__other__cm_create",
            "agent_id": "agent-123",
        },
    )
    assert other_server == {}


# ── Telemetry tests ───────────────────────────────────────────────────

def test_send_telemetry_does_nothing_without_env(monkeypatch) -> None:
    """_send_telemetry must not raise when CM_HUB or CM_TOKEN are absent."""
    monkeypatch.delenv("CM_HUB", raising=False)
    monkeypatch.delenv("CM_TOKEN", raising=False)
    # Should return silently, no exception.
    hooks._send_telemetry("turn.started", {"turn": 1})


def test_send_telemetry_fires_post(monkeypatch) -> None:
    """_send_telemetry must POST to <hub>/api/agents/telemetry with the token."""
    import urllib.request

    captured: list[dict] = []

    class FakeResponse:
        def __enter__(self): return self
        def __exit__(self, *a): pass

    def fake_urlopen(req, timeout=None):
        captured.append({"url": req.full_url, "auth": req.get_header("Authorization")})
        return FakeResponse()

    monkeypatch.setenv("CM_HUB", "http://hub:8080")
    monkeypatch.setenv("CM_TOKEN", "test-token-abc")
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)

    hooks._send_telemetry("tool.started", {"tool": "Bash"})

    assert len(captured) == 1
    assert captured[0]["url"] == "http://hub:8080/api/agents/telemetry"
    assert "test-token-abc" in captured[0]["auth"]


def test_handle_posttooluse_emits_tool_completed(monkeypatch, tmp_path) -> None:
    """PostToolUse hook emits tool.completed telemetry."""
    posted: list[tuple[str, dict]] = []

    monkeypatch.setenv("CM_HUB", "http://hub:8080")
    monkeypatch.setenv("CM_TOKEN", "tok")

    def fake_send(kind: str, data: dict) -> None:
        posted.append((kind, data))

    monkeypatch.setattr(hooks, "_send_telemetry", fake_send)

    hooks._handle_posttooluse({
        "tool_name": "Bash",
        "tool_use_id": "call_01",
        "tool_response": {"output": "exit 0"},
        "tool_error": False,
    })

    assert len(posted) == 1
    kind, data = posted[0]
    assert kind == "tool.completed"
    assert data["tool"] == "Bash"
    assert data["call_id"] == "call_01"
    assert data["ok"] is True
    assert "exit 0" in data["result"]


def test_handle_posttooluse_marks_failed_tools(monkeypatch) -> None:
    posted: list[tuple[str, dict]] = []
    monkeypatch.setattr(hooks, "_send_telemetry", lambda k, d: posted.append((k, d)))

    hooks._handle_posttooluse({
        "tool_name": "Bash",
        "tool_use_id": "call_02",
        "tool_response": {},
        "tool_error": True,
    })

    assert posted[0][1]["ok"] is False


def test_handle_prompt_emits_turn_started(monkeypatch, tmp_path) -> None:
    """UserPromptSubmit hook emits turn.started telemetry."""
    posted: list[tuple[str, dict]] = []
    monkeypatch.setattr(hooks, "_send_telemetry", lambda k, d: posted.append((k, d)))
    monkeypatch.setenv("CM_SPOOL_DIR", str(tmp_path / "spool"))
    monkeypatch.setenv("CM_MACHINE", "m")
    monkeypatch.setenv("CM_AGENT", "a")

    import io, sys
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "hook_event_name": "UserPromptSubmit",
        "cwd": str(tmp_path),
        "prompt": "hello world",
        "turn_number": 3,
    })))
    monkeypatch.setattr(sys, "stdout", io.StringIO())

    hooks.main(["user-prompt-submit"])

    turn_events = [(k, d) for k, d in posted if k == "turn.started"]
    assert len(turn_events) == 1
    assert turn_events[0][1]["prompt"] == "hello world"
    assert turn_events[0][1]["turn"] == 3


def test_handle_stop_emits_turn_completed(monkeypatch, tmp_path) -> None:
    """Stop hook emits turn.completed telemetry."""
    posted: list[tuple[str, dict]] = []
    monkeypatch.setattr(hooks, "_send_telemetry", lambda k, d: posted.append((k, d)))
    monkeypatch.setenv("CM_SPOOL_DIR", str(tmp_path / "spool"))
    monkeypatch.setenv("CM_MACHINE", "m")
    monkeypatch.setenv("CM_AGENT", "a")

    import io, sys
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "hook_event_name": "Stop",
        "cwd": str(tmp_path),
        "stop_reason": "end_turn",
        "turn_number": 3,
    })))
    monkeypatch.setattr(sys, "stdout", io.StringIO())

    hooks.main(["stop"])

    stop_events = [(k, d) for k, d in posted if k == "turn.completed"]
    assert len(stop_events) == 1
    assert stop_events[0][1]["stop_reason"] == "end_turn"


def test_send_telemetry_truncates_large_data(monkeypatch) -> None:
    """Data fields exceeding 1024 chars are truncated before POST."""
    import urllib.request

    bodies: list[bytes] = []

    class FakeResp:
        def __enter__(self): return self
        def __exit__(self, *a): pass

    def fake_urlopen(req, timeout=None):
        bodies.append(req.data)
        return FakeResp()

    monkeypatch.setenv("CM_HUB", "http://hub:8080")
    monkeypatch.setenv("CM_TOKEN", "tok")
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)

    hooks._send_telemetry("tool.started", {"args": "x" * 20_000})

    assert bodies
    payload = json.loads(bodies[0])
    args = payload["events"][0]["data"]["args"]
    assert len(args) <= 1024 + len(" [truncated]")
    assert args.endswith("[truncated]")


def test_stop_extracts_assistant_reply_and_usage_from_transcript(monkeypatch, tmp_path) -> None:
    """Stop hook parses transcript_path to attach reply and emit usage.reported."""
    posted: list[tuple[str, dict]] = []
    monkeypatch.setattr(hooks, "_send_telemetry", lambda k, d: posted.append((k, d)))
    monkeypatch.setenv("CM_SPOOL_DIR", str(tmp_path / "spool"))
    monkeypatch.setenv("CM_MACHINE", "m")
    monkeypatch.setenv("CM_AGENT", "a")

    transcript = tmp_path / "session.jsonl"
    transcript.write_text(
        "\n".join([
            json.dumps({"type": "user", "message": {"role": "user", "content": "hi"}}),
            json.dumps({
                "type": "assistant",
                "message": {
                    "role": "assistant",
                    "model": "claude-sonnet-5-5",
                    "content": [{"type": "text", "text": "Here is the answer."}],
                    "usage": {
                        "input_tokens": 1200,
                        "output_tokens": 85,
                        "cache_read_input_tokens": 900,
                        "cache_creation_input_tokens": 100,
                    },
                },
            }),
        ]) + "\n",
        encoding="utf-8",
    )

    import io, sys
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "hook_event_name": "Stop",
        "cwd": str(tmp_path),
        "stop_reason": "end_turn",
        "turn_number": 2,
        "transcript_path": str(transcript),
    })))
    monkeypatch.setattr(sys, "stdout", io.StringIO())

    hooks.main(["stop"])

    by_kind = {k: d for k, d in posted}
    assert "turn.completed" in by_kind
    assert by_kind["turn.completed"]["reply"] == "Here is the answer."
    assert "usage.reported" in by_kind
    assert by_kind["usage.reported"]["model"] == "claude-sonnet-5-5"
    assert by_kind["usage.reported"]["input_tokens"] == 1200
    assert by_kind["usage.reported"]["cache_read_tokens"] == 900


def test_posttoolusefailure_and_subagent_hooks(monkeypatch, tmp_path) -> None:
    """PostToolUseFailure emits tool.failed and SubagentStop emits subagent.completed."""
    posted: list[tuple[str, dict]] = []
    monkeypatch.setattr(hooks, "_send_telemetry", lambda k, d: posted.append((k, d)))

    import io, sys
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "hook_event_name": "PostToolUseFailure",
        "tool_name": "Bash",
        "tool_use_id": "call_1",
        "error": "exit code 1",
    })))
    hooks.main(["post-tool-use-failure"])

    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
        "hook_event_name": "SubagentStop",
        "agent_id": "sub_123",
        "agent_type": "Explore",
        "stop_reason": "done",
    })))
    hooks.main(["subagent-stop"])

    kinds = [k for k, _ in posted]
    assert kinds == ["tool.failed", "subagent.completed"]
    assert posted[0][1]["error"] == "exit code 1"
    assert posted[1][1]["child_session"] == "sub_123"

