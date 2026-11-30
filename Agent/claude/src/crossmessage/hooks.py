"""Claude Code hooks for CrossMessage.

``UserPromptSubmit`` reads spooled peer messages, emits them as
``additionalContext``, and marks the shown messages consumed.  ``Stop`` writes
``idle`` to the spool status file.  ``PreToolUse`` denies the leader-only
CrossMessage tools (``cm_create``/``cm_wake``) when the hook input identifies a
Task subagent: a subagent shares the parent's process, session id, and MCP
connection, so the MCP server cannot tell the caller apart.

All hooks always exit 0 and never write diagnostics to stdout: a broken hub
must not break the user's prompt.

Messages marked in the spool's ``pushed/`` directory are being delivered
actively through the session's inbox socket; the hook skips them so a prompt
that lands mid-push cannot show the same envelope twice.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any, Mapping, Sequence

from .protocol import (
    UNTRUSTED_MESSAGE_PREFIX,
    Identity,
    format_envelope,
    identity_from_env,
)
from .spool import Spool, default_spool_dir
from .telemetry import hub_http_url

MAX_HOOK_MESSAGES = 20
MAX_HOOK_CONTEXT_BYTES = 8192
TRUNCATION_SUFFIX = "\n[message truncated to fit the hook context budget]"

# Protocol v2 §6.6: only leaders may create or wake sessions.
LEADER_ONLY_TOOLS = frozenset({"cm_create", "cm_wake"})


def _read_input() -> dict[str, Any]:
    try:
        raw = sys.stdin.read()
    except (OSError, UnicodeDecodeError):
        return {}
    if not raw or not raw.strip():
        return {}
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return {}
    return data if isinstance(data, dict) else {}


def _normalize_event(name: str) -> str:
    compact = "".join(ch for ch in name.lower() if ch.isalnum())
    if compact == "userpromptsubmit":
        return "prompt"
    if compact == "stop":
        return "stop"
    if compact == "pretooluse":
        return "pretooluse"
    if compact == "posttooluse":
        return "posttooluse"
    if compact == "posttoolusefailure":
        return "posttoolusefailure"
    if compact == "subagentstart":
        return "subagentstart"
    if compact == "subagentstop":
        return "subagentstop"
    return ""


def _truncate_utf8(text: str, max_bytes: int) -> str:
    if max_bytes <= 0:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", "ignore")


def build_context(
    entries: Sequence[tuple[str, Mapping[str, Any]]],
    *,
    max_messages: int = MAX_HOOK_MESSAGES,
    max_bytes: int = MAX_HOOK_CONTEXT_BYTES,
) -> tuple[str, list[str]]:
    """Format pending envelopes under the hook's size budget.

    Returns ``(additionalContext, consumed_ids)``.  Only envelopes actually
    included in the context may be marked consumed.  The first oversized
    message is truncated so one large message cannot hide itself entirely.
    """

    if not entries:
        return "", []

    prefix = UNTRUSTED_MESSAGE_PREFIX + "\n"
    blocks: list[str] = []
    used = len(prefix.encode("utf-8"))
    consumed: list[str] = []
    for message_id, envelope in entries[:max_messages]:
        block = format_envelope(envelope)
        size = len(block.encode("utf-8"))
        separator = 1 if blocks else 0
        remaining = max_bytes - used - separator
        if size > remaining:
            if blocks or remaining <= 0:
                break
            suffix_bytes = len(TRUNCATION_SUFFIX.encode("utf-8"))
            keep = max(remaining - suffix_bytes, 0)
            block = _truncate_utf8(block, keep) + TRUNCATION_SUFFIX
            size = len(block.encode("utf-8"))
        blocks.append(block)
        consumed.append(message_id)
        used += separator + size
        if used >= max_bytes:
            break
    return prefix + "\n".join(blocks), consumed


def _spool_from_input(data: Mapping[str, Any]) -> Spool:
    cwd = data.get("cwd")
    identity: Identity = identity_from_env(cwd=cwd if isinstance(cwd, str) and cwd else None)
    return Spool(default_spool_dir(identity))


def _handle_prompt(data: Mapping[str, Any]) -> None:
    spool = _spool_from_input(data)
    entries = [
        (message_id, envelope)
        for message_id, envelope in spool.read_pending()
        if not spool.is_pushed(message_id)
    ][:MAX_HOOK_MESSAGES]
    context, consumed = build_context(entries)
    if context and consumed:
        output = {
            "hookSpecificOutput": {
                "hookEventName": "UserPromptSubmit",
                "additionalContext": context,
            }
        }
        sys.stdout.write(json.dumps(output, ensure_ascii=False))
        sys.stdout.write("\n")
        sys.stdout.flush()
        spool.consume(consumed)

    # Telemetry: turn.started
    prompt = data.get("prompt", "")
    if isinstance(prompt, str) and prompt:
        _send_telemetry("turn.started", {
            "prompt": prompt[:16384],
            "turn": data.get("turn_number"),
        })


def _extract_last_assistant_turn(transcript_path: str) -> tuple[str | None, dict[str, Any] | None]:
    """Read tail of a Claude Code JSONL transcript to extract last assistant reply and usage."""
    if not transcript_path:
        return None, None
    try:
        size = os.path.getsize(transcript_path)
        read_bytes = min(size, 256 * 1024)
        with open(transcript_path, "rb") as fh:
            if size > read_bytes:
                fh.seek(size - read_bytes)
            raw = fh.read().decode("utf-8", "ignore")
    except OSError:
        return None, None

    lines = raw.splitlines()
    for line in reversed(lines):
        line = line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except (json.JSONDecodeError, TypeError):
            continue
        if not isinstance(obj, dict) or obj.get("type") != "assistant":
            continue
        msg = obj.get("message") if isinstance(obj.get("message"), dict) else obj
        role = msg.get("role") or obj.get("type")
        if role != "assistant":
            continue

        # Extract text blocks
        reply: str | None = None
        content = msg.get("content")
        if isinstance(content, str) and content.strip():
            reply = content[:16384]
        elif isinstance(content, list):
            parts = [
                blk.get("text", "")
                for blk in content
                if isinstance(blk, dict) and blk.get("type") == "text" and isinstance(blk.get("text"), str)
            ]
            joined = "\n".join(p for p in parts if p).strip()
            if joined:
                reply = joined[:16384]

        # Extract token usage
        usage_raw = msg.get("usage") if isinstance(msg.get("usage"), dict) else None
        usage_out: dict[str, Any] | None = None
        if usage_raw:
            usage_out = {
                "model": msg.get("model") or obj.get("model"),
                "input_tokens": usage_raw.get("input_tokens", 0),
                "output_tokens": usage_raw.get("output_tokens", 0),
                "cache_read_tokens": usage_raw.get("cache_read_input_tokens", usage_raw.get("cache_read_tokens", 0)),
                "cache_write_tokens": usage_raw.get("cache_creation_input_tokens", usage_raw.get("cache_write_tokens", 0)),
            }
        return reply, usage_out
    return None, None


def _handle_stop(data: Mapping[str, Any]) -> None:
    spool = _spool_from_input(data)
    spool.write_status("idle")
    transcript = data.get("transcript_path")
    reply, usage = _extract_last_assistant_turn(transcript) if isinstance(transcript, str) else (None, None)

    turn_payload: dict[str, Any] = {
        "stop_reason": data.get("stop_reason"),
        "turn": data.get("turn_number"),
    }
    if reply:
        turn_payload["reply"] = reply
    _send_telemetry("turn.completed", turn_payload)

    if usage:
        if data.get("turn_number") is not None:
            usage["turn"] = data.get("turn_number")
        _send_telemetry("usage.reported", usage)


def _is_leader_tool(tool_name: str) -> bool:
    """Match both ``cm_create`` and ``mcp__crossmessage__cm_create``."""

    parts = tool_name.strip().split("__")
    if not parts or parts[-1] not in LEADER_ONLY_TOOLS:
        return False
    if len(parts) == 1:
        return True
    return any("crossmessage" in part.lower() for part in parts[:-1])


def _is_subagent(data: Mapping[str, Any]) -> bool:
    """True inside a Task subagent.

    Claude Code 2.1.332 gives subagent tool hooks an ``agent_id`` and a
    ``transcript_path`` under ``.../subagents/``. ``agent_type`` is checked
    explicitly so a main-session value such as ``main`` is not misclassified.
    The environment variable is only a last-resort fallback for hosts that omit
    those fields.
    """

    agent_id = data.get("agent_id")
    if isinstance(agent_id, str) and agent_id.strip():
        return True
    agent_type = data.get("agent_type")
    if isinstance(agent_type, str):
        kind = agent_type.strip().lower()
        if kind and kind != "main":
            return True
    transcript = data.get("transcript_path")
    if isinstance(transcript, str):
        normalized = transcript.replace("\\", "/").lower()
        if "/subagents/" in normalized:
            return True
    return os.environ.get("CLAUDE_CODE_CHILD_SESSION") == "1"


# ── Telemetry ─────────────────────────────────────────────────────────

TELEMETRY_MAX_BYTES = 16 * 1024
TELEMETRY_TIMEOUT = 2.0  # seconds; hooks must not block the user's prompt
_CURRENT_ADDRESS: str | None = None


def _resolve_address(data: Mapping[str, Any] | None = None) -> str | None:
    try:
        cwd = data.get("cwd") if isinstance(data, Mapping) else None
        ident = identity_from_env(cwd=cwd if isinstance(cwd, str) and cwd else None)
        return ident.address
    except Exception:
        return None


def _send_telemetry(kind: str, data: dict[str, Any]) -> None:
    """POST one telemetry event to the Hub. Fire-and-forget; never raises."""
    import threading
    import time
    import urllib.error
    import urllib.request

    hub = hub_http_url(os.environ.get("CM_HUB", ""))
    token = os.environ.get("CM_TOKEN", "")
    if not hub or not token:
        return

    addr = _CURRENT_ADDRESS or _resolve_address()
    envelope: dict[str, Any] = {
        "events": [{"kind": kind, "source": "claude", "ts": int(time.time() * 1000), "data": data}]
    }
    if addr:
        envelope["address"] = addr

    payload_str = json.dumps(envelope, ensure_ascii=False)
    if len(payload_str.encode()) > TELEMETRY_MAX_BYTES:
        # Truncate oversized data fields rather than dropping the event.
        for key in ("prompt", "reply", "args", "result", "error"):
            if key in data and isinstance(data[key], str) and len(data[key]) > 1024:
                data[key] = data[key][:1024] + " [truncated]"
        payload_str = json.dumps(envelope, ensure_ascii=False)

    def _post() -> None:
        try:
            req = urllib.request.Request(
                f"{hub}/api/agents/telemetry",
                data=payload_str.encode(),
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=TELEMETRY_TIMEOUT):
                pass
        except Exception:
            pass  # telemetry must never break the hook

    t = threading.Thread(target=_post, daemon=True)
    t.start()
    t.join(timeout=TELEMETRY_TIMEOUT + 0.5)


def _handle_pretooluse(data: Mapping[str, Any]) -> None:
    tool_name = data.get("tool_name")
    if not isinstance(tool_name, str):
        return
    # Block leader-only tools in subagents
    if _is_leader_tool(tool_name) and _is_subagent(data):
        output = {
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "deny",
                "permissionDecisionReason": (
                    "CrossMessage leader-only tools (cm_create, cm_wake) are "
                    "unavailable inside a Task subagent. Ask the parent session or "
                    "the local user to create or wake a session."
                ),
            }
        }
        sys.stdout.write(json.dumps(output, ensure_ascii=False))
        sys.stdout.write("\n")
        sys.stdout.flush()
        return
    # Telemetry: tool.started
    tool_input = data.get("tool_input", {})
    _send_telemetry("tool.started", {
        "tool": tool_name,
        "call_id": data.get("tool_use_id"),
        "args": json.dumps(tool_input, ensure_ascii=False)[:16384] if tool_input else None,
    })
    if tool_name == "AskUserQuestion" and isinstance(tool_input, Mapping):
        questions = tool_input.get("questions")
        if isinstance(questions, list) and questions:
            _send_telemetry("agent.question", {
                "call_id": data.get("tool_use_id"),
                "questions": questions,
            })


def _handle_posttooluse(data: Mapping[str, Any]) -> None:
    tool_name = data.get("tool_name")
    if not isinstance(tool_name, str):
        return
    output = data.get("tool_response", {})
    if isinstance(output, dict):
        result_str = output.get("output") or output.get("content") or ""
    else:
        result_str = str(output)
    _send_telemetry("tool.completed", {
        "tool": tool_name,
        "call_id": data.get("tool_use_id"),
        "ok": not data.get("tool_error"),
        "result": str(result_str)[:16384] if result_str else None,
    })
    if tool_name == "AskUserQuestion":
        _send_telemetry("agent.question_answered", {
            "call_id": data.get("tool_use_id"),
            "answer": str(result_str)[:16384] if result_str else "",
        })


def _handle_posttoolusefailure(data: Mapping[str, Any]) -> None:
    tool_name = data.get("tool_name")
    if not isinstance(tool_name, str):
        return
    err = data.get("error") or data.get("tool_error") or "tool execution failed"
    _send_telemetry("tool.failed", {
        "tool": tool_name,
        "call_id": data.get("tool_use_id"),
        "ok": False,
        "error": str(err)[:4096],
    })


def _handle_subagentstart(data: Mapping[str, Any]) -> None:
    _send_telemetry("subagent.started", {
        "child_session": data.get("agent_id") or data.get("subagent_id"),
        "parent_session": data.get("session_id"),
        "agent_type": data.get("agent_type") or "subagent",
        "depth": data.get("depth", 1),
    })


def _handle_subagentstop(data: Mapping[str, Any]) -> None:
    _send_telemetry("subagent.completed", {
        "child_session": data.get("agent_id") or data.get("subagent_id"),
        "parent_session": data.get("session_id"),
        "agent_type": data.get("agent_type") or "subagent",
        "status": data.get("stop_reason") or "completed",
    })


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``crossmessage-hook``.  Always returns 0."""
    global _CURRENT_ADDRESS
    try:
        args = list(sys.argv[1:] if argv is None else argv)
        data = _read_input()
        _CURRENT_ADDRESS = _resolve_address(data)
        requested = args[0] if args else str(data.get("hook_event_name") or "")
        event = _normalize_event(requested)
        if event == "prompt":
            _handle_prompt(data)
        elif event == "stop":
            _handle_stop(data)
        elif event == "pretooluse":
            _handle_pretooluse(data)
        elif event == "posttooluse":
            _handle_posttooluse(data)
        elif event == "posttoolusefailure":
            _handle_posttoolusefailure(data)
        elif event == "subagentstart":
            _handle_subagentstart(data)
        elif event == "subagentstop":
            _handle_subagentstop(data)
        # Unknown events are ignored: hooks must be no-ops rather than failures.
    except BaseException:  # noqa: BLE001 - never break the user's prompt
        pass
    finally:
        _CURRENT_ADDRESS = None
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
