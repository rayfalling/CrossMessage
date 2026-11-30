"""Claude Code transcript tailer, activity state machine & Hub telemetry uploader.

Runs inside ``crossmessage-mcp`` so every connected Claude Code session
automatically reports conversation turns, tool calls/results, AskUserQuestion
prompts, token usage, and accurate busy/idle presence to the Hub.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import urllib.request
import uuid as uuid_mod
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

logger = logging.getLogger("crossmessage.telemetry")

TELEMETRY_MAX_FIELD_CHARS = 14_000
TELEMETRY_TIMEOUT = 3.0
INITIAL_TAIL_BYTES = 128 * 1024
BATCH_SIZE = 50
THINKING_STALE_SECONDS = 120.0

_INTERNAL_TAG_RE = re.compile(
    r"^\s*<(?:local-command-[a-z-]+|command-name|command-message|command-args|system-reminder|ide_[a-z_]+|task-notification)\b",
    re.IGNORECASE,
)

_TASK_NOTIF_RE = re.compile(r"<task-notification>(.*?)</task-notification>", re.DOTALL | re.IGNORECASE)
_XML_TAG_CACHE: dict[str, re.Pattern[str]] = {}
_MONITOR_STARTED_RE = re.compile(r"Monitor started\s*\(\s*task\s+([A-Za-z0-9_-]{4,64})", re.IGNORECASE)
_BG_CMD_STARTED_RE = re.compile(r"Command running in background with ID:\s*([A-Za-z0-9_-]{4,64})", re.IGNORECASE)
_TASK_ID_FROM_RESULT_RE = re.compile(
    r"(?:\btask\s+|ID:\s*|task_id['\"]?\s*[:=]\s*['\"]?)([A-Za-z0-9_-]{4,64})",
    re.IGNORECASE,
)
_FAST_TASK_KEYWORDS = (
    "Monitor",
    "run_in_background",
    "Command running in background",
    "task-notification",
    "TaskStop",
)
MAX_MONITOR_TIMEOUT_MS = 1_800_000
DEFAULT_MONITOR_TIMEOUT_MS = 300_000


def _xml_tag(block: str, tag: str) -> str:
    pat = _XML_TAG_CACHE.get(tag)
    if pat is None:
        pat = re.compile(rf"<{tag}>(.*?)</{tag}>", re.DOTALL | re.IGNORECASE)
        _XML_TAG_CACHE[tag] = pat
    m = pat.search(block)
    return m.group(1).strip() if m else ""


def _parse_task_notifications(text: str) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    for m in _TASK_NOTIF_RE.finditer(text):
        body = m.group(1)
        out.append({
            "task_id": _xml_tag(body, "task-id"),
            "tool_use_id": _xml_tag(body, "tool-use-id"),
            "status": _xml_tag(body, "status"),
            "summary": _xml_tag(body, "summary"),
            "event": _xml_tag(body, "event"),
        })
    return out


def _is_internal_user_text(text: str) -> bool:
    """True for Claude Code local CLI commands/meta wrappers that do not start an LLM turn."""
    s = text.strip()
    if not s:
        return True
    if _INTERNAL_TAG_RE.match(s):
        return True
    if s.startswith("[Request interrupted by user"):
        return True
    return False


def _deterministic_event_id(rec_uuid: str, kind: str, subkey: str = "") -> str:
    return str(uuid_mod.uuid5(uuid_mod.NAMESPACE_URL, f"cm-claude:{rec_uuid}:{kind}:{subkey}"))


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

    if session_id:
        filename = f"{session_id}.jsonl"
        for proj in root.iterdir():
            if not proj.is_dir():
                continue
            cand = proj / filename
            if cand.is_file():
                return cand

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
        self._tool_descs: dict[str, str] = {}  # call_id -> description/command snippet (for Ctrl+B bg)
        self._pending_task_meta: dict[str, tuple[str, str, int, int | None]] = {}  # call_id -> (kind, detail, ts_ms, expires_at)
        self._active_tasks: dict[str, dict[str, Any]] = {}  # task_id -> {kind, detail, started_ts, expires_at}
        self._tool_use_to_task: dict[str, str] = {}  # tool_use_id -> task_id
        self._seen_task_notifs: set[str] = set()
        self._agent_calls: dict[str, tuple[str, int]] = {}  # call_id -> (agent_type, ts_ms)
        self._question_call_ids: set[str] = set()
        self._pending_question_id: str | None = None
        self._turn_count = 0
        self._in_turn = False
        self._turn_completed_emitted = False
        self._last_turn_start_ms: int | None = None
        self._last_activity_ts_ms: int = 0
        self._last_stop_reason: str | None = None
        self._turn_reply_parts: list[str] = []

    def desired_status(self, now: float | None = None) -> str:
        """Compute accurate Hub presence status ('busy' or 'idle') from live turn/tool state."""
        cur_ms = int((time.time() if now is None else now) * 1000)
        if self._pending_question_id is not None or self._tool_starts:
            return "busy"
        if self._in_turn and (cur_ms - self._last_activity_ts_ms) < int(THINKING_STALE_SECONDS * 1000):
            return "busy"
        return "idle"

    def _prescan_active_tasks(self, end_offset: int) -> list[dict[str, Any]]:
        """Fast scan of the skipped prefix of a large transcript to recover still-running Monitors/bg shells."""
        if end_offset <= 0:
            return []
        pending: dict[str, tuple[str, str, int, int | None]] = {}
        descs: dict[str, str] = {}
        active: dict[str, dict[str, Any]] = {}
        now_ms = int(time.time() * 1000)

        try:
            with open(self.path, "rb") as fh:
                raw_prefix = fh.read(end_offset)
        except OSError:
            return []

        for raw_line in raw_prefix.splitlines():
            if not any(kw.encode("ascii") in raw_line for kw in _FAST_TASK_KEYWORDS):
                continue
            try:
                obj = json.loads(raw_line.decode("utf-8", "ignore"))
            except (json.JSONDecodeError, TypeError):
                continue
            if not isinstance(obj, dict):
                continue
            rt = obj.get("type")
            ts = _parse_ts_ms(obj.get("timestamp"))
            if rt == "queue-operation" and obj.get("operation") == "enqueue":
                c = obj.get("content")
                if isinstance(c, str) and "<task-notification>" in c:
                    for notif in _parse_task_notifications(c):
                        if notif["task_id"] and notif["status"]:
                            active.pop(notif["task_id"], None)
            elif rt == "assistant":
                c = (obj.get("message") or {}).get("content")
                if isinstance(c, list):
                    for blk in c:
                        if not isinstance(blk, dict) or blk.get("type") != "tool_use":
                            continue
                        n = str(blk.get("name") or "")
                        inp = blk.get("input") if isinstance(blk.get("input"), dict) else {}
                        cid = str(blk.get("id") or "")
                        if n == "Monitor" and cid:
                            desc = str(inp.get("description") or (inp.get("ws") or {}).get("url", "") or inp.get("command") or "monitor")[:200]
                            tmo = min(int(inp.get("timeout_ms") or DEFAULT_MONITOR_TIMEOUT_MS), MAX_MONITOR_TIMEOUT_MS)
                            pending[cid] = ("monitor", desc, ts, ts + tmo)
                        elif n in ("Bash", "PowerShell") and cid:
                            desc = str(inp.get("description") or inp.get("command") or n)[:200]
                            descs[cid] = desc
                            if inp.get("run_in_background"):
                                pending[cid] = ("background", desc, ts, None)
                        elif n == "TaskStop":
                            stop_tid = str(inp.get("task_id") or inp.get("shell_id") or "")
                            if stop_tid:
                                active.pop(stop_tid, None)
            elif rt == "user":
                c = (obj.get("message") or {}).get("content")
                if isinstance(c, str) and "<task-notification>" in c:
                    for notif in _parse_task_notifications(c):
                        if notif["task_id"] and notif["status"]:
                            active.pop(notif["task_id"], None)
                elif isinstance(c, list):
                    for blk in c:
                        if not isinstance(blk, dict):
                            continue
                        if blk.get("type") == "tool_result":
                            cid = str(blk.get("tool_use_id") or "")
                            res_text = _extract_tool_result_text(blk.get("content"))
                            if cid in pending:
                                tk, td, tstart, texp = pending.pop(cid)
                                if not blk.get("is_error"):
                                    m = _MONITOR_STARTED_RE.search(res_text) or _BG_CMD_STARTED_RE.search(res_text) or _TASK_ID_FROM_RESULT_RE.search(res_text)
                                    tid = m.group(1) if m else cid
                                    active[tid] = {"kind": tk, "detail": td, "started_ts": tstart, "expires_at": texp, "tool_use_id": cid}
                                    self._tool_use_to_task[cid] = tid
                            elif not blk.get("is_error"):
                                m_bg = _BG_CMD_STARTED_RE.search(res_text)
                                if m_bg:
                                    tid = m_bg.group(1)
                                    active[tid] = {"kind": "background", "detail": descs.get(cid, "background shell"), "started_ts": ts, "expires_at": None, "tool_use_id": cid}
                                    if cid:
                                        self._tool_use_to_task[cid] = tid
                        elif blk.get("type") == "text" and isinstance(blk.get("text"), str) and "<task-notification>" in blk["text"]:
                            for notif in _parse_task_notifications(blk["text"]):
                                if notif["task_id"] and notif["status"]:
                                    active.pop(notif["task_id"], None)

        events: list[dict[str, Any]] = []
        for tid, info in active.items():
            exp = info.get("expires_at")
            if exp is not None and exp <= now_ms:
                continue
            self._active_tasks[tid] = info
            data: dict[str, Any] = {
                "task_id": tid,
                "kind": info["kind"],
                "status": "running",
                "detail": _clip(info["detail"], 2000),
                "tool_use_id": info.get("tool_use_id"),
            }
            if exp is not None:
                data["expires_at"] = exp
            events.append({
                "event_id": _deterministic_event_id(tid, "task.started", "prescan"),
                "kind": "task.started",
                "source": "claude",
                "ts": info["started_ts"],
                "data": data,
            })
        return events

    def _expire_stale_monitors(self) -> list[dict[str, Any]]:
        now_ms = int(time.time() * 1000)
        expired_ids = [
            tid for tid, info in self._active_tasks.items()
            if info.get("expires_at") is not None and info["expires_at"] <= now_ms
        ]
        out: list[dict[str, Any]] = []
        for tid in expired_ids:
            info = self._active_tasks.pop(tid)
            exp = info["expires_at"]
            dur = max(0, exp - info["started_ts"]) if info.get("started_ts") else None
            ev: dict[str, Any] = {
                "event_id": _deterministic_event_id(tid, "task.completed", "expired"),
                "kind": "task.completed",
                "source": "claude",
                "ts": exp,
                "data": {
                    "task_id": tid,
                    "kind": info["kind"],
                    "status": "expired",
                    "detail": "monitor expired",
                },
            }
            if dur is not None:
                ev["data"]["duration_ms"] = dur
            out.append(ev)
        return out

    def poll(self) -> list[dict[str, Any]]:
        """Read newly appended JSONL lines and return telemetry event dicts."""
        try:
            size = self.path.stat().st_size
        except OSError:
            return []

        events: list[dict[str, Any]] = []
        if not self._initialized:
            self._initialized = True
            if size > self._initial_tail_bytes:
                self._offset = size - self._initial_tail_bytes
                events.extend(self._prescan_active_tasks(self._offset))
        elif size < self._offset:
            self._offset = 0

        if size <= self._offset:
            events.extend(self._expire_stale_monitors())
            return events

        try:
            with open(self.path, "rb") as fh:
                fh.seek(self._offset)
                chunk = fh.read()
        except OSError:
            return events

        if not chunk:
            events.extend(self._expire_stale_monitors())
            return events

        last_nl = chunk.rfind(b"\n")
        if last_nl < 0:
            return events

        raw = chunk[: last_nl + 1]
        skip_first = self._offset > 0 and self._turn_count == 0 and not self._seen_uuids
        self._offset += len(raw)

        lines = raw.decode("utf-8", "ignore").splitlines()
        if skip_first and lines:
            lines = lines[1:]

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
        events.extend(self._expire_stale_monitors())
        for ev in events:
            if ev.get("kind") in ("turn.started", "turn.message", "tool.started", "tool.completed", "tool.failed", "agent.question"):
                ts_val = ev.get("ts")
                if isinstance(ts_val, int) and ts_val > self._last_activity_ts_ms:
                    self._last_activity_ts_ms = ts_val
        return events

    def _emit_task_notifications(self, text: str, ts: int, rec_uuid: str) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for idx, notif in enumerate(_parse_task_notifications(text)):
            tid = notif["task_id"] or self._tool_use_to_task.get(notif["tool_use_id"], "") or notif["tool_use_id"]
            if not tid:
                continue
            status = notif["status"].lower()
            summary = notif["summary"]
            ev_line = notif.get("event", "")
            dedup = f"{tid}:{status}:{ts}:{ev_line[:40]}"
            if dedup in self._seen_task_notifs:
                continue
            self._seen_task_notifs.add(dedup)

            # Progress event (e.g. Monitor emitted a stdout line, no terminal <status>)
            if not status:
                info = self._active_tasks.get(tid)
                kind = info["kind"] if info else "monitor"
                detail = f"{summary}: {ev_line}" if (summary and ev_line) else (ev_line or summary)
                if info and detail:
                    info["detail"] = detail
                p_ev: dict[str, Any] = {
                    "event_id": _deterministic_event_id(rec_uuid or tid, "task.progress", f"{tid}:{ts}:{idx}"),
                    "kind": "task.progress",
                    "source": "claude",
                    "ts": ts,
                    "data": {
                        "task_id": tid,
                        "kind": kind,
                        "status": "running",
                        "detail": _clip(detail, 2000),
                    },
                }
                out.append(p_ev)
                continue

            # Terminal status (completed | failed | killed | stopped | expired)
            info = self._active_tasks.pop(tid, None)
            kind = info["kind"] if info else "background"
            started_ts = info["started_ts"] if info else 0
            dur = max(0, ts - started_ts) if started_ts else None
            tuid = notif["tool_use_id"]
            if tuid and tuid in self._agent_calls:
                agent_type, a_start = self._agent_calls.pop(tuid)
                a_dur = max(0, ts - a_start) if a_start else dur
                s_ev: dict[str, Any] = {
                    "kind": "subagent.completed",
                    "source": "claude",
                    "ts": ts,
                    "data": {
                        "child_session": tid,
                        "agent_type": agent_type,
                        "status": status,
                        "detail": _clip(summary, 2000),
                    },
                }
                if a_dur is not None:
                    s_ev["data"]["duration_ms"] = a_dur
                s_ev["event_id"] = _deterministic_event_id(rec_uuid or tid, "subagent.completed", f"{tid}:{idx}")
                out.append(s_ev)
            ev: dict[str, Any] = {
                "kind": "task.completed",
                "source": "claude",
                "ts": ts,
                "data": {
                    "task_id": tid,
                    "kind": kind,
                    "status": status,
                    "detail": _clip(summary, 2000),
                },
            }
            if dur is not None:
                ev["data"]["duration_ms"] = dur
            ev["event_id"] = _deterministic_event_id(rec_uuid or tid, "task.completed", f"{tid}:{idx}")
            out.append(ev)
        return out

    def _start_new_turn(self, ts: int, prompt: str, rec_uuid: str = "") -> dict[str, Any]:
        self._turn_count += 1
        self._in_turn = True
        self._turn_completed_emitted = False
        self._last_turn_start_ms = ts
        self._last_stop_reason = None
        self._turn_reply_parts = []
        ev: dict[str, Any] = {
            "kind": "turn.started",
            "source": "claude",
            "ts": ts,
            "data": {"turn": self._turn_count, "prompt": _clip(prompt)},
        }
        if rec_uuid:
            ev["event_id"] = _deterministic_event_id(rec_uuid, "turn.started")
        return ev

    def _process_record(self, obj: Mapping[str, Any]) -> list[dict[str, Any]]:
        rec_type = obj.get("type")

        # Authoritative Claude Code turn-end marker: {"type":"system","subtype":"turn_duration","durationMs":...}
        if rec_type == "system" and obj.get("subtype") == "turn_duration":
            ts = _parse_ts_ms(obj.get("timestamp"))
            dur = obj.get("durationMs")
            self._in_turn = False
            self._tool_starts.clear()
            self._pending_question_id = None
            if not self._turn_completed_emitted and self._turn_count > 0:
                self._turn_completed_emitted = True
                data: dict[str, Any] = {
                    "turn": self._turn_count,
                    "stop_reason": self._last_stop_reason or "end_turn",
                }
                if isinstance(dur, (int, float)):
                    data["duration_ms"] = int(dur)
                if self._turn_reply_parts:
                    data["reply"] = _clip("\n".join(self._turn_reply_parts))
                ev: dict[str, Any] = {"kind": "turn.completed", "source": "claude", "ts": ts, "data": data}
                rec_uuid = str(obj.get("uuid") or f"td-{ts}")
                ev["event_id"] = _deterministic_event_id(rec_uuid, "turn.completed")
                return [ev]
            return []

        # Monitor events and background task completions are queued as queue-operation/enqueue.
        if rec_type == "queue-operation" and obj.get("operation") == "enqueue":
            c = obj.get("content")
            if isinstance(c, str) and "<task-notification>" in c:
                ts = _parse_ts_ms(obj.get("timestamp"))
                return self._emit_task_notifications(c, ts, f"qop-{ts}")
            return []

        if rec_type not in ("user", "assistant"):
            return []

        # Skip Claude Code meta/synthetic user wrappers (system reminders, local commands).
        if obj.get("isMeta") is True:
            return []

        uuid = obj.get("uuid")
        rec_uuid = uuid if isinstance(uuid, str) else ""
        if rec_uuid:
            if rec_uuid in self._seen_uuids:
                return []
            self._seen_uuids.add(rec_uuid)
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
                if "<task-notification>" in text:
                    out.extend(self._emit_task_notifications(text, ts, rec_uuid))
                elif text and not _is_internal_user_text(text):
                    out.append(self._start_new_turn(ts, text, rec_uuid))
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
                        data = {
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
                        kind_name = "tool.failed" if is_err else "tool.completed"
                        ev = {
                            "kind": kind_name,
                            "source": "claude",
                            "ts": ts,
                            "data": data,
                        }
                        if rec_uuid or call_id:
                            ev["event_id"] = _deterministic_event_id(rec_uuid or call_id, kind_name, call_id)
                        out.append(ev)

                        # Resolve background task / Monitor started from its tool_result (including Ctrl+B).
                        if call_id and call_id in self._pending_task_meta:
                            t_kind, t_detail, t_start, t_exp = self._pending_task_meta.pop(call_id)
                            if not is_err:
                                m_id = (
                                    _MONITOR_STARTED_RE.search(res_text)
                                    or _BG_CMD_STARTED_RE.search(res_text)
                                    or _TASK_ID_FROM_RESULT_RE.search(res_text)
                                )
                                tid = m_id.group(1) if m_id else call_id
                                self._active_tasks[tid] = {
                                    "kind": t_kind,
                                    "detail": t_detail,
                                    "started_ts": t_start,
                                    "expires_at": t_exp,
                                    "tool_use_id": call_id,
                                }
                                self._tool_use_to_task[call_id] = tid
                                ts_data: dict[str, Any] = {
                                    "task_id": tid,
                                    "kind": t_kind,
                                    "status": "running",
                                    "detail": _clip(t_detail, 2000),
                                    "tool_use_id": call_id,
                                }
                                if t_exp is not None:
                                    ts_data["expires_at"] = t_exp
                                ts_ev: dict[str, Any] = {
                                    "kind": "task.started",
                                    "source": "claude",
                                    "ts": t_start,
                                    "data": ts_data,
                                }
                                ts_ev["event_id"] = _deterministic_event_id(rec_uuid or call_id, "task.started", tid)
                                out.append(ts_ev)
                        elif not is_err:
                            m_bg = _BG_CMD_STARTED_RE.search(res_text)
                            m_mon = _MONITOR_STARTED_RE.search(res_text) if not m_bg else None
                            if m_bg or m_mon:
                                tid = (m_bg or m_mon).group(1)
                                t_kind = "background" if m_bg else "monitor"
                                t_detail = self._tool_descs.get(call_id, tool_name or t_kind)
                                t_exp = (ts + DEFAULT_MONITOR_TIMEOUT_MS) if m_mon else None
                                self._active_tasks[tid] = {
                                    "kind": t_kind,
                                    "detail": t_detail,
                                    "started_ts": started_ts or ts,
                                    "expires_at": t_exp,
                                    "tool_use_id": call_id,
                                }
                                if call_id:
                                    self._tool_use_to_task[call_id] = tid
                                ts_data = {
                                    "task_id": tid,
                                    "kind": t_kind,
                                    "status": "running",
                                    "detail": _clip(t_detail, 2000),
                                    "tool_use_id": call_id or None,
                                }
                                if t_exp is not None:
                                    ts_data["expires_at"] = t_exp
                                out.append({
                                    "event_id": _deterministic_event_id(rec_uuid or call_id or tid, "task.started", tid),
                                    "kind": "task.started",
                                    "source": "claude",
                                    "ts": started_ts or ts,
                                    "data": ts_data,
                                })

                        # Synchronous Agent tool_result completes subagent (async ones finish via task-notification).
                        if call_id and call_id in self._agent_calls and "async" not in res_text.lower() and "background" not in res_text.lower():
                            agent_type, a_start = self._agent_calls.pop(call_id)
                            a_dur = max(0, ts - a_start) if a_start else dur
                            s_ev = {
                                "kind": "subagent.completed",
                                "source": "claude",
                                "ts": ts,
                                "data": {
                                    "child_session": call_id,
                                    "agent_type": agent_type,
                                    "status": "failed" if is_err else "completed",
                                },
                            }
                            if a_dur is not None:
                                s_ev["data"]["duration_ms"] = a_dur
                            s_ev["event_id"] = _deterministic_event_id(rec_uuid or call_id, "subagent.completed", call_id)
                            out.append(s_ev)

                        if call_id and call_id in self._question_call_ids:
                            self._question_call_ids.discard(call_id)
                            if self._pending_question_id == call_id:
                                self._pending_question_id = None
                            q_ev: dict[str, Any] = {
                                "kind": "agent.question_answered",
                                "source": "claude",
                                "ts": ts,
                                "data": {
                                    "call_id": call_id,
                                    "answer": res_text,
                                },
                            }
                            q_ev["event_id"] = _deterministic_event_id(rec_uuid or call_id, "agent.question_answered", call_id)
                            out.append(q_ev)
                    elif btype == "text" and isinstance(blk.get("text"), str):
                        t = blk["text"].strip()
                        if "<task-notification>" in t:
                            out.extend(self._emit_task_notifications(t, ts, rec_uuid))
                        elif t and not _is_internal_user_text(t):
                            text_parts.append(t)
                if text_parts:
                    out.append(self._start_new_turn(ts, "\n".join(text_parts), rec_uuid))

        elif rec_type == "assistant":
            content = msg.get("content")
            msg_id = str(msg.get("id") or uuid or "")
            stop_reason = msg.get("stop_reason")
            if isinstance(stop_reason, str) and stop_reason:
                self._last_stop_reason = stop_reason

            usage = msg.get("usage")
            if isinstance(usage, Mapping) and msg_id and msg_id not in self._seen_usage_msg_ids:
                self._seen_usage_msg_ids.add(msg_id)
                out.append({
                    "event_id": _deterministic_event_id(msg_id, "usage.reported"),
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

            has_tool_use = False
            reply_parts: list[str] = []
            if isinstance(content, list):
                for blk in content:
                    if not isinstance(blk, Mapping):
                        continue
                    btype = blk.get("type")
                    if btype == "tool_use":
                        has_tool_use = True
                        self._in_turn = True
                        call_id = str(blk.get("id") or "")
                        if call_id and call_id in self._seen_tool_uses:
                            continue
                        if call_id:
                            self._seen_tool_uses.add(call_id)
                        tool_name = str(blk.get("name") or "tool")
                        if call_id:
                            self._tool_starts[call_id] = (tool_name, ts)
                        raw_input = blk.get("input")
                        args_str = (
                            _clip(json.dumps(raw_input, ensure_ascii=False))
                            if raw_input is not None
                            else None
                        )
                        t_ev: dict[str, Any] = {
                            "kind": "tool.started",
                            "source": "claude",
                            "ts": ts,
                            "data": {
                                "tool": tool_name,
                                "call_id": call_id or None,
                                "args": args_str,
                            },
                        }
                        if rec_uuid or call_id:
                            t_ev["event_id"] = _deterministic_event_id(rec_uuid or call_id, "tool.started", call_id)
                        out.append(t_ev)
                        if tool_name == "Monitor" and isinstance(raw_input, Mapping) and call_id:
                            desc = str(
                                raw_input.get("description")
                                or (raw_input.get("ws") or {}).get("url", "")
                                or raw_input.get("command")
                                or "monitor"
                            )[:200]
                            tmo = min(int(raw_input.get("timeout_ms") or DEFAULT_MONITOR_TIMEOUT_MS), MAX_MONITOR_TIMEOUT_MS)
                            self._pending_task_meta[call_id] = ("monitor", desc, ts, ts + tmo)
                        elif tool_name in ("Bash", "PowerShell") and isinstance(raw_input, Mapping) and call_id:
                            desc = str(raw_input.get("description") or raw_input.get("command") or tool_name)[:200]
                            self._tool_descs[call_id] = desc
                            if raw_input.get("run_in_background"):
                                self._pending_task_meta[call_id] = ("background", desc, ts, None)
                        elif tool_name == "TaskStop" and isinstance(raw_input, Mapping):
                            stop_tid = str(raw_input.get("task_id") or raw_input.get("shell_id") or "")
                            if stop_tid:
                                info_t = self._active_tasks.pop(stop_tid, None)
                                kind_t = info_t["kind"] if info_t else "background"
                                t_start = info_t["started_ts"] if info_t else 0
                                dur_t = max(0, ts - t_start) if t_start else None
                                st_ev: dict[str, Any] = {
                                    "kind": "task.completed",
                                    "source": "claude",
                                    "ts": ts,
                                    "data": {
                                        "task_id": stop_tid,
                                        "kind": kind_t,
                                        "status": "stopped",
                                        "detail": "stopped by TaskStop",
                                    },
                                }
                                if dur_t is not None:
                                    st_ev["data"]["duration_ms"] = dur_t
                                st_ev["event_id"] = _deterministic_event_id(rec_uuid or call_id or stop_tid, "task.completed", stop_tid)
                                out.append(st_ev)
                        elif tool_name == "Agent" and isinstance(raw_input, Mapping) and call_id:
                            sub_type = str(raw_input.get("subagent_type") or raw_input.get("name") or "Agent")
                            sub_desc = str(raw_input.get("description") or "")[:200]
                            self._agent_calls[call_id] = (sub_type, ts)
                            sa_ev: dict[str, Any] = {
                                "kind": "subagent.started",
                                "source": "claude",
                                "ts": ts,
                                "data": {
                                    "child_session": call_id,
                                    "agent_type": sub_type,
                                    "detail": sub_desc,
                                    "depth": 1,
                                },
                            }
                            sa_ev["event_id"] = _deterministic_event_id(rec_uuid or call_id, "subagent.started", call_id)
                            out.append(sa_ev)
                        elif tool_name == "AskUserQuestion" and isinstance(raw_input, Mapping):
                            questions = raw_input.get("questions")
                            if isinstance(questions, list) and questions:
                                if call_id:
                                    self._question_call_ids.add(call_id)
                                    self._pending_question_id = call_id
                                q_ev: dict[str, Any] = {
                                    "kind": "agent.question",
                                    "source": "claude",
                                    "ts": ts,
                                    "data": {
                                        "call_id": call_id or None,
                                        "questions": questions,
                                    },
                                }
                                if rec_uuid or call_id:
                                    q_ev["event_id"] = _deterministic_event_id(rec_uuid or call_id, "agent.question", call_id)
                                out.append(q_ev)
                    elif btype == "text" and isinstance(blk.get("text"), str):
                        t = blk["text"].strip()
                        if t:
                            reply_parts.append(t)

            if reply_parts:
                joined = "\n".join(reply_parts)
                self._turn_reply_parts.append(joined)
                is_final = (
                    stop_reason in ("end_turn", "max_tokens", "stop_sequence")
                    and not has_tool_use
                    and not self._tool_starts
                )
                if is_final:
                    self._in_turn = False
                    self._turn_completed_emitted = True
                    dur = max(0, ts - self._last_turn_start_ms) if self._last_turn_start_ms else None
                    data = {
                        "turn": max(self._turn_count, 1),
                        "stop_reason": stop_reason,
                        "reply": _clip(joined),
                    }
                    if dur is not None:
                        data["duration_ms"] = dur
                    c_ev: dict[str, Any] = {
                        "kind": "turn.completed",
                        "source": "claude",
                        "ts": ts,
                        "data": data,
                    }
                    if rec_uuid or msg_id:
                        c_ev["event_id"] = _deterministic_event_id(rec_uuid or msg_id, "turn.completed")
                    out.append(c_ev)
                else:
                    # Intermediate narration before tool_use — keep turn open/running.
                    m_ev: dict[str, Any] = {
                        "kind": "turn.message",
                        "source": "claude",
                        "ts": ts,
                        "data": {
                            "turn": max(self._turn_count, 1),
                            "text": _clip(joined),
                        },
                    }
                    if rec_uuid or msg_id:
                        m_ev["event_id"] = _deterministic_event_id(rec_uuid or msg_id, "turn.message")
                    out.append(m_ev)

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
    last_sent_status: str | None = None
    last_gen = -1

    while True:
        try:
            client = runtime.client
            if client is None:
                return
            if client.connected:
                gen = getattr(client, "connection_generation", 0)
                if gen != last_gen:
                    last_gen = gen
                    last_sent_status = None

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
                    desired = tailer.desired_status()
                    if desired != last_sent_status:
                        try:
                            await client.set_status(desired)
                            last_sent_status = desired
                        except Exception:  # noqa: BLE001
                            logger.debug("telemetry status update failed", exc_info=True)
            else:
                last_gen = -1
                last_sent_status = None
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            logger.debug("telemetry poller iteration failed", exc_info=True)
        await asyncio.sleep(interval)
