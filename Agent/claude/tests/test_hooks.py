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
