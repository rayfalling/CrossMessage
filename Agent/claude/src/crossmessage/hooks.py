"""Claude Code hooks for CrossMessage.

``UserPromptSubmit`` reads spooled peer messages, emits them as
``additionalContext``, and marks the shown messages consumed.  ``Stop`` writes
``idle`` to the spool status file.  Both hooks always exit 0 and never write
diagnostics to stdout: a broken hub must not break the user's prompt.

Messages marked in the spool's ``pushed/`` directory are being delivered
actively through the session's inbox socket; the hook skips them so a prompt
that lands mid-push cannot show the same envelope twice.
"""

from __future__ import annotations

import json
import sys
from typing import Any, Mapping, Sequence

from .protocol import (
    UNTRUSTED_MESSAGE_PREFIX,
    Identity,
    format_envelope,
    identity_from_env,
)
from .spool import Spool, default_spool_dir

MAX_HOOK_MESSAGES = 20
MAX_HOOK_CONTEXT_BYTES = 8192
TRUNCATION_SUFFIX = "\n[message truncated to fit the hook context budget]"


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
    if not context or not consumed:
        return
    output = {
        "hookSpecificOutput": {
            "hookEventName": "UserPromptSubmit",
            "additionalContext": context,
        }
    }
    sys.stdout.write(json.dumps(output, ensure_ascii=False))
    sys.stdout.write("\n")
    sys.stdout.flush()
    # Consume only after the context has been delivered to the harness.  If
    # stdout fails (broken pipe), the messages stay pending for the next turn.
    spool.consume(consumed)


def _handle_stop(data: Mapping[str, Any]) -> None:
    spool = _spool_from_input(data)
    spool.write_status("idle")


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``crossmessage-hook``.  Always returns 0."""

    try:
        args = list(sys.argv[1:] if argv is None else argv)
        data = _read_input()
        requested = args[0] if args else str(data.get("hook_event_name") or "")
        event = _normalize_event(requested)
        if event == "prompt":
            _handle_prompt(data)
        elif event == "stop":
            _handle_stop(data)
        # Unknown events are ignored: hooks must be no-ops rather than failures.
    except BaseException:  # noqa: BLE001 - never break the user's prompt
        pass
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
