"""Claude Code transcript tailer & Hub telemetry uploader.

Runs inside ``crossmessage-mcp`` so every connected Claude Code session
automatically reports conversation turns, tool calls/results, and token usage
to the Hub without requiring manual hook configuration.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

logger = logging.getLogger("crossmessage.telemetry")

TELEMETRY_MAX_FIELD_CHARS = 14_000
TELEMETRY_TIMEOUT = 3.0
INITIAL_TAIL_BYTES = 128 * 1024
BATCH_SIZE = 50


def hub_http_url(hub: str) -> str:
    """Convert a Hub ws:// / wss:// / http:// / https:// URL to HTTP base URL."""
    url = (hub or "").strip().rstrip("/")
    if not url:
        return ""
    if url.startswith("ws://"):
        url = "http://" + url[5:]
    elif url.startswith("wss://"):
        url = "https://" + url[6:]
    elif not url.startswith(("http://", "https://")):
        url = "http://" + url
    if url.endswith("/ws"):
        url = url[:-3]
    return url.rstrip("/")


def _parse_ts_ms(raw: Any) -> int:
    if isinstance(raw, (int, float)) and raw > 0:
        return int(raw)
    if isinstance(raw, str) and raw:
        try:
            iso = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
            return int(datetime.fromisoformat(iso).timestamp() * 1000)
        except ValueError:
            pass
    return int(time.time() * 1000)


def _clip(text: str, limit: int = TELEMETRY_MAX_FIELD_CHARS) -> str:
    if len(text) <= limit:
        return text
    return text[:limit] + " [truncated]"


def _encode_claude_project_dir(cwd: str) -> str:
    """Encode cwd using Claude Code's project folder convention (non-alnum -> '-')."""
    normalized = os.path.abspath(os.path.expanduser(cwd))
    return re.sub(r"[^A-Za-z0-9]", "-", normalized)


def find_transcript_path(
    session_id: str | None = None,
    cwd: str | None = None,
    *,
    projects_root: Path | None = None,
    started_at: float | None = None,
) -> Path | None:
    """Locate the active Claude Code session JSONL transcript."""
    root = projects_root or (Path.home() / ".claude" / "projects")
    if not root.is_dir():
        return None

    # 1. Exact match by session_id across all project folders.
    if session_id:
        filename = f"{session_id}.jsonl"
        for proj in root.iterdir():
            if not proj.is_dir():
                continue
            cand = proj / filename
            if cand.is_file():
                return cand

    # 2. Match project directory derived from cwd and pick the newest .jsonl.
    if cwd:
        encoded = _encode_claude_project_dir(cwd).lower()
        target_dir: Path | None = None
        for proj in root.iterdir():
            if proj.is_dir() and proj.name.lower() == encoded:
                target_dir = proj
                break
        if target_dir is not None:
            candidates = [p for p in target_dir.glob("*.jsonl") if p.is_file()]
            if candidates:
                newest = max(candidates, key=lambda p: p.stat().st_mtime)
                # Accept if recently active (within 30 min of MCP startup or after startup).
                if started_at is None or newest.stat().st_mtime >= started_at - 1800:
                    return newest
    return None


def _extract_tool_result_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, dict) and isinstance(item.get("text"), str):
                parts.append(item["text"])
            elif isinstance(item, str):
                parts.append(item)
        return "\n".join(parts)
    if content is None:
        return ""
    try:
        return json.dumps(content, ensure_ascii=False)
    except TypeError:
        return str(content)


class TranscriptTailer:
    """Incrementally tails a Claude Code JSONL transcript into Hub telemetry events."""

    def __init__(self, path: Path, *, initial_tail_bytes: int = INITIAL_TAIL_BYTES) -> None:
        self.path = path
        self._offset = 0
        self._initialized = False
        self._initial_tail_bytes = initial_tail_bytes
        self._seen_uuids: set[str] = set()
        self._seen_usage_msg_ids: set[str] = set()
        self._seen_tool_uses: set[str] = set()
        self._seen_tool_results: set[str] = set()
        self._tool_starts: dict[str, tuple[str, int]] = {}  # call_id -> (tool_name, ts_ms)
        self._turn_count = 0
        self._last_turn_start_ms: int | None = None

    def poll(self) -> list[dict[str, Any]]:
        """Read newly appended JSONL lines and return telemetry event dicts."""
        try:
            size = self.path.stat().st_size
        except OSError:
            return []

        if not self._initialized:
            self._initialized = True
            if size > self._initial_tail_bytes:
                self._offset = size - self._initial_tail_bytes
        elif size < self._offset:
            # File truncated / rotated
            self._offset = 0

        if size <= self._offset:
            return []

        try:
            with open(self.path, "rb") as fh:
                fh.seek(self._offset)
                chunk = fh.read()
        except OSError:
            return []

        if not chunk:
            return []

        # Only consume complete newline-terminated lines so partial writes aren't dropped.
        last_nl = chunk.rfind(b"\n")
        if last_nl < 0:
            return []

        raw = chunk[: last_nl + 1]
        skip_first = self._offset > 0 and self._turn_count == 0 and not self._seen_uuids
        self._offset += len(raw)

        lines = raw.decode("utf-8", "ignore").splitlines()
        if skip_first and lines:
            # If we seeked mid-file on initial open, discard the potentially partial first line.
            lines = lines[1:]

        events: list[dict[str, Any]] = []
        for line in lines:
            line = line.strip()
            if not line or not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except (json.JSONDecodeError, TypeError):
                continue
            if isinstance(obj, dict):
                events.extend(self._process_record(obj))
        return events

    def _process_record(self, obj: Mapping[str, Any]) -> list[dict[str, Any]]:
        rec_type = obj.get("type")
        if rec_type not in ("user", "assistant"):
            return []

        uuid = obj.get("uuid")
        if isinstance(uuid, str) and uuid:
            if uuid in self._seen_uuids:
                return []
            self._seen_uuids.add(uuid)
            if len(self._seen_uuids) > 10_000:
                self._seen_uuids.clear()

        msg = obj.get("message")
        if not isinstance(msg, Mapping):
            return []
        ts = _parse_ts_ms(obj.get("timestamp"))
        out: list[dict[str, Any]] = []

        if rec_type == "user":
            content = msg.get("content")
            if isinstance(content, str):
                text = content.strip()
                if text and not text.startswith("<local-command-caveat>"):
                    self._turn_count += 1
                    self._last_turn_start_ms = ts
                    out.append({
                        "kind": "turn.started",
                        "source": "claude",
                        "ts": ts,
                        "data": {"turn": self._turn_count, "prompt": _clip(text)},
                    })
            elif isinstance(content, list):
                text_parts: list[str] = []
                for blk in content:
                    if not isinstance(blk, Mapping):
                        continue
                    btype = blk.get("type")
                    if btype == "tool_result":
                        call_id = str(blk.get("tool_use_id") or "")
                        if call_id and call_id in self._seen_tool_results:
                            continue
                        if call_id:
                            self._seen_tool_results.add(call_id)
                        tool_name, started_ts = self._tool_starts.pop(call_id, ("tool", 0))
                        dur = max(0, ts - started_ts) if started_ts else None
                        is_err = bool(blk.get("is_error"))
                        res_text = _clip(_extract_tool_result_text(blk.get("content")))
                        data: dict[str, Any] = {
                            "tool": tool_name,
                            "call_id": call_id or None,
                            "ok": not is_err,
                        }
                        if dur is not None:
                            data["duration_ms"] = dur
                        if is_err:
                            data["error"] = res_text or "tool error"
                        elif res_text:
                            data["result"] = res_text
                        out.append({
                            "kind": "tool.failed" if is_err else "tool.completed",
                            "source": "claude",
                            "ts": ts,
                            "data": data,
                        })
                    elif btype == "text" and isinstance(blk.get("text"), str):
                        t = blk["text"].strip()
                        if t and not t.startswith("<system-reminder>"):
                            text_parts.append(t)
                if text_parts:
                    self._turn_count += 1
                    self._last_turn_start_ms = ts
                    out.append({
                        "kind": "turn.started",
                        "source": "claude",
                        "ts": ts,
                        "data": {"turn": self._turn_count, "prompt": _clip("\n".join(text_parts))},
                    })

        elif rec_type == "assistant":
            content = msg.get("content")
            msg_id = str(msg.get("id") or uuid or "")
            usage = msg.get("usage")
            if isinstance(usage, Mapping) and msg_id and msg_id not in self._seen_usage_msg_ids:
                self._seen_usage_msg_ids.add(msg_id)
                out.append({
                    "kind": "usage.reported",
                    "source": "claude",
                    "ts": ts,
                    "data": {
                        "turn": max(self._turn_count, 1),
                        "model": msg.get("model") or "unknown",
                        "input_tokens": int(usage.get("input_tokens") or 0),
                        "output_tokens": int(usage.get("output_tokens") or 0),
                        "cache_read_tokens": int(
                            usage.get("cache_read_input_tokens")
                            or usage.get("cache_read_tokens")
                            or 0
                        ),
                        "cache_write_tokens": int(
                            usage.get("cache_creation_input_tokens")
                            or usage.get("cache_write_tokens")
                            or 0
                        ),
                    },
                })

            if isinstance(content, list):
                reply_parts: list[str] = []
                for blk in content:
                    if not isinstance(blk, Mapping):
                        continue
                    btype = blk.get("type")
                    if btype == "tool_use":
                        call_id = str(blk.get("id") or "")
                        if call_id and call_id in self._seen_tool_uses:
                            continue
                        if call_id:
                            self._seen_tool_uses.add(call_id)
                        tool_name = str(blk.get("name") or "tool")
                        if call_id:
                            self._tool_starts[call_id] = (tool_name, ts)
                        raw_input = blk.get("input")
                        args_str = _clip(json.dumps(raw_input, ensure_ascii=False)) if raw_input is not None else None
                        out.append({
                            "kind": "tool.started",
                            "source": "claude",
                            "ts": ts,
                            "data": {
                                "tool": tool_name,
                                "call_id": call_id or None,
                                "args": args_str,
                            },
                        })
                    elif btype == "text" and isinstance(blk.get("text"), str):
                        t = blk["text"].strip()
                        if t:
                            reply_parts.append(t)
                if reply_parts:
                    dur = max(0, ts - self._last_turn_start_ms) if self._last_turn_start_ms else None
                    data = {
                        "turn": max(self._turn_count, 1),
                        "stop_reason": msg.get("stop_reason") or "end_turn",
                        "reply": _clip("\n".join(reply_parts)),
                    }
                    if dur is not None:
                        data["duration_ms"] = dur
                    out.append({
                        "kind": "turn.completed",
                        "source": "claude",
                        "ts": ts,
                        "data": data,
                    })

        return out


def post_telemetry_batch(
    hub: str,
    token: str,
    events: list[dict[str, Any]],
    *,
    agent_id: str | None = None,
    address: str | None = None,
    timeout: float = TELEMETRY_TIMEOUT,
) -> bool:
    """POST a batch of telemetry events to Hub HTTP API. Never raises."""
    base = hub_http_url(hub)
    if not base or not token or not events:
        return False
    payload: dict[str, Any] = {"events": events[:100]}
    if agent_id:
        payload["agent_id"] = agent_id
    if address:
        payload["address"] = address
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        f"{base}/api/agents/telemetry",
        data=data,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 300
    except Exception as exc:  # noqa: BLE001
        logger.debug("telemetry POST failed: %s", exc)
        return False


async def telemetry_poller(runtime: Any, interval: float = 1.5) -> None:
    """Background task inside MCP server that tails the Claude transcript and uploads telemetry."""
    if str(os.environ.get("CM_TELEMETRY", "1")).strip().lower() in {"0", "false", "off", "no"}:
        return

    started_at = time.time()
    tailer: TranscriptTailer | None = None
    last_path: Path | None = None

    while True:
        try:
            client = runtime.client
            if client is None:
                return
            if client.connected:
                agent_id = getattr(client, "agent_id", None)
                address = runtime.identity.address if runtime.identity else None
                token = (
                    getattr(client, "_token", None)
                    or getattr(client, "token", None)
                    or os.environ.get("CM_TOKEN", "")
                )
                session_id = (
                    getattr(client, "_session_id", None)
                    or getattr(client, "session", None)
                    or os.environ.get("CLAUDE_CODE_SESSION_ID")
                )
                cwd = runtime.identity.cwd if runtime.identity else os.getcwd()

                path = find_transcript_path(session_id, cwd, started_at=started_at)
                if path is not None and path != last_path:
                    last_path = path
                    tailer = TranscriptTailer(path)
                    logger.info("telemetry watching transcript: %s", path)

                if tailer is not None and token and (agent_id or address):
                    events = await asyncio.to_thread(tailer.poll)
                    for i in range(0, len(events), BATCH_SIZE):
                        batch = events[i : i + BATCH_SIZE]
                        await asyncio.to_thread(
                            post_telemetry_batch,
                            runtime.hub,
                            token,
                            batch,
                            agent_id=agent_id,
                            address=address,
                        )
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            logger.debug("telemetry poller iteration failed", exc_info=True)
        await asyncio.sleep(interval)
