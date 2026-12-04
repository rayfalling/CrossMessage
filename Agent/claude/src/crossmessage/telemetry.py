"""Claude Code transcript tailer, activity state machine & Hub telemetry uploader.

Runs inside ``crossmessage-mcp`` so every connected Claude Code session
automatically reports conversation turns, tool calls/results, AskUserQuestion
prompts, token usage, and accurate busy/idle presence to the Hub.
"""

from __future__ import annotations

import asyncio
import ctypes
import json
import logging
import os
import re
import subprocess
import sys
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
_AGENT_ID_FROM_RESULT_RE = re.compile(
    r"\bagent_?id\s*[:=]\s*([A-Za-z0-9_.:-]{3,128})",
    re.IGNORECASE,
)
_AGENT_NAME_FROM_RESULT_RE = re.compile(
    r"^name\s*:\s*([A-Za-z0-9_.:-]{1,128})\s*$",
    re.IGNORECASE | re.MULTILINE,
)
_TEAMMATE_MSG_RE = re.compile(
    r'<teammate-message\b[^>]*teammate_id=["\']([^"\']+)["\'][^>]*>(.*?)</teammate-message>',
    re.DOTALL | re.IGNORECASE,
)
_ASYNC_LAUNCH_STATUSES = frozenset({"async_launched", "teammate_spawned"})
_ASYNC_LAUNCH_PHRASES = (
    "async",
    "background",
    "spawned successfully",
    "is now running",
)
_CACHED_CLAUDE_PID: int | None = None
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


def _parent_pid_map_windows() -> dict[int, int]:
    """Snapshot PID -> parent PID on Windows via kernel32 without spawning subprocesses."""
    if os.name != "nt":
        return {}
    TH32CS_SNAPPROCESS = 0x00000002
    INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value

    class PROCESSENTRY32W(ctypes.Structure):
        _fields_ = [
            ("dwSize", ctypes.c_uint32),
            ("cntUsage", ctypes.c_uint32),
            ("th32ProcessID", ctypes.c_uint32),
            ("th32DefaultHeapID", ctypes.c_size_t),
            ("th32ModuleID", ctypes.c_uint32),
            ("cntThreads", ctypes.c_uint32),
            ("th32ParentProcessID", ctypes.c_uint32),
            ("pcPriClassBase", ctypes.c_long),
            ("dwFlags", ctypes.c_uint32),
            ("szExeFile", ctypes.c_wchar * 260),
        ]

    kernel32 = ctypes.windll.kernel32
    kernel32.CreateToolhelp32Snapshot.restype = ctypes.c_void_p
    snap = kernel32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
    if not snap or snap == INVALID_HANDLE_VALUE:
        return {}
    parents: dict[int, int] = {}
    try:
        entry = PROCESSENTRY32W()
        entry.dwSize = ctypes.sizeof(PROCESSENTRY32W)
        if kernel32.Process32FirstW(ctypes.c_void_p(snap), ctypes.byref(entry)):
            while True:
                parents[int(entry.th32ProcessID)] = int(entry.th32ParentProcessID)
                if not kernel32.Process32NextW(ctypes.c_void_p(snap), ctypes.byref(entry)):
                    break
    finally:
        kernel32.CloseHandle(ctypes.c_void_p(snap))
    return parents


def _ancestor_pids(max_depth: int = 12) -> list[int]:
    """Return ancestor PIDs starting from the parent of the current process."""
    cur = os.getpid()
    out: list[int] = []
    seen = {cur}
    if os.name == "nt":
        parents = _parent_pid_map_windows()
        for _ in range(max_depth):
            ppid = parents.get(cur)
            if not ppid or ppid in seen:
                break
            out.append(ppid)
            seen.add(ppid)
            cur = ppid
        return out

    # POSIX: walk /proc/<pid>/stat on Linux, fall back to `ps` on macOS/BSD.
    for _ in range(max_depth):
        ppid: int | None = None
        if cur == os.getpid():
            ppid = os.getppid()
        else:
            stat_path = Path(f"/proc/{cur}/stat")
            if stat_path.is_file():
                try:
                    raw = stat_path.read_text(encoding="utf-8", errors="ignore")
                    rparen = raw.rfind(")")
                    if rparen >= 0:
                        fields = raw[rparen + 2 :].split()
                        if len(fields) >= 2:
                            ppid = int(fields[1])
                except (OSError, ValueError):
                    ppid = None
            elif sys.platform == "darwin":
                try:
                    res = subprocess.run(
                        ["ps", "-o", "ppid=", "-p", str(cur)],
                        capture_output=True,
                        text=True,
                        timeout=1.0,
                        check=False,
                    )
                    if res.returncode == 0 and res.stdout.strip().isdigit():
                        ppid = int(res.stdout.strip())
                except (OSError, subprocess.SubprocessError):
                    ppid = None
        if not ppid or ppid <= 1 or ppid in seen:
            break
        out.append(ppid)
        seen.add(ppid)
        cur = ppid
    return out


def discover_claude_session_file(
    env: Mapping[str, str] | None = None,
    *,
    sessions_root: Path | None = None,
) -> Path | None:
    """Locate the owning Claude Code process's live ``~/.claude/sessions/<pid>.json``."""
    global _CACHED_CLAUDE_PID
    env_map = os.environ if env is None else env
    root = sessions_root or (Path.home() / ".claude" / "sessions")
    if not root.is_dir():
        return None

    env_pid = (env_map.get("CLAUDE_PID") or "").strip()
    if env_pid.isdigit():
        cand = root / f"{env_pid}.json"
        if cand.is_file():
            return cand

    if sessions_root is None and _CACHED_CLAUDE_PID is not None:
        cand = root / f"{_CACHED_CLAUDE_PID}.json"
        if cand.is_file():
            return cand

    for pid in _ancestor_pids():
        cand = root / f"{pid}.json"
        if cand.is_file():
            if sessions_root is None:
                _CACHED_CLAUDE_PID = pid
            return cand
    return None


def read_live_claude_session(
    env: Mapping[str, str] | None = None,
    *,
    sessions_root: Path | None = None,
) -> dict[str, Any] | None:
    """Read the owning Claude Code session metadata JSON (updated live on ``/clear``)."""
    path = discover_claude_session_file(env, sessions_root=sessions_root)
    if path is None:
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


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
        self._agent_id_to_call: dict[str, str] = {}  # agent_id / teammate name -> call_id
        self._question_call_ids: set[str] = set()
        self._pending_question_id: str | None = None
        self._turn_count = 0
        self._in_turn = False
        self._turn_completed_emitted = False
        self._last_turn_start_ms: int | None = None
        self._last_activity_ts_ms: int = 0
        self._last_stop_reason: str | None = None
        self._model: str | None = None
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
            if self._initial_tail_bytes > 0 and size > self._initial_tail_bytes:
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

    def _complete_subagent(
        self,
        call_id: str,
        *,
        ts: int,
        status: str,
        rec_uuid: str,
        detail: str = "",
        agent_id: str = "",
        fallback_dur: int | None = None,
        subkey: str = "",
    ) -> dict[str, Any] | None:
        if not call_id or call_id not in self._agent_calls:
            return None
        agent_type, a_start = self._agent_calls.pop(call_id)
        for k in [key for key, cid in self._agent_id_to_call.items() if cid == call_id]:
            self._agent_id_to_call.pop(k, None)
        a_dur = max(0, ts - a_start) if a_start else fallback_dur
        s_data: dict[str, Any] = {
            "child_session": call_id,
            "agent_type": agent_type,
            "status": status,
        }
        if agent_id:
            s_data["agent_id"] = agent_id
        if detail:
            s_data["detail"] = _clip(detail, 2000)
        if a_dur is not None:
            s_data["duration_ms"] = a_dur
        return {
            "event_id": _deterministic_event_id(
                rec_uuid or call_id, "subagent.completed", subkey or call_id
            ),
            "kind": "subagent.completed",
            "source": "claude",
            "ts": ts,
            "data": s_data,
        }

    def _emit_teammate_shutdowns(self, text: str, ts: int, rec_uuid: str) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for idx, m in enumerate(_TEAMMATE_MSG_RE.finditer(text)):
            tm_id = m.group(1).strip()
            body = m.group(2).strip()
            if not tm_id or not body:
                continue
            is_shutdown = False
            try:
                parsed = json.loads(body)
                if isinstance(parsed, dict):
                    ptype = str(parsed.get("type") or "").lower()
                    if ptype == "shutdown_approved" or (
                        ptype == "shutdown_response" and parsed.get("approve") is True
                    ):
                        is_shutdown = True
            except (json.JSONDecodeError, TypeError):
                pass
            if not is_shutdown:
                continue
            call_id = self._agent_id_to_call.get(tm_id) or (
                tm_id if tm_id in self._agent_calls else ""
            )
            if call_id:
                s_ev = self._complete_subagent(
                    call_id,
                    ts=ts,
                    status="completed",
                    rec_uuid=rec_uuid or tm_id,
                    detail="teammate shutdown approved",
                    agent_id=tm_id,
                    subkey=f"{call_id}:shutdown:{idx}",
                )
                if s_ev is not None:
                    out.append(s_ev)
        return out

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
            sub_call_id = (
                tuid
                if (tuid and tuid in self._agent_calls)
                else self._agent_id_to_call.get(tid, "")
            )
            if sub_call_id:
                s_ev = self._complete_subagent(
                    sub_call_id,
                    ts=ts,
                    status=status,
                    rec_uuid=rec_uuid or tid,
                    detail=summary,
                    agent_id=tid,
                    fallback_dur=dur,
                    subkey=f"{sub_call_id}:{idx}",
                )
                if s_ev is not None:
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
            if isinstance(c, str):
                ts = _parse_ts_ms(obj.get("timestamp"))
                q_out: list[dict[str, Any]] = []
                if "<task-notification>" in c:
                    q_out.extend(self._emit_task_notifications(c, ts, f"qop-{ts}"))
                if "<teammate-message" in c:
                    q_out.extend(self._emit_teammate_shutdowns(c, ts, f"qop-{ts}"))
                return q_out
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
            tool_use_result = obj.get("toolUseResult")
            if isinstance(content, str):
                text = content.strip()
                if "<task-notification>" in text:
                    out.extend(self._emit_task_notifications(text, ts, rec_uuid))
                elif "<teammate-message" in text:
                    out.extend(self._emit_teammate_shutdowns(text, ts, rec_uuid))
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

                        # Synchronous Agent tool_result completes subagent; async/teammate launches finish via
                        # task-notification, TaskStop, or teammate shutdown_approved.
                        if call_id and call_id in self._agent_calls:
                            lowered = res_text.lower()
                            tur = tool_use_result if isinstance(tool_use_result, Mapping) else None
                            is_async_launch = (not is_err) and (
                                (
                                    tur is not None
                                    and (
                                        tur.get("isAsync") is True
                                        or str(tur.get("status") or "").lower() in _ASYNC_LAUNCH_STATUSES
                                    )
                                )
                                or any(phrase in lowered for phrase in _ASYNC_LAUNCH_PHRASES)
                            )
                            if is_async_launch:
                                aliases: list[str] = []
                                if tur is not None:
                                    for key in ("agentId", "agent_id", "teammate_id", "name"):
                                        val = tur.get(key)
                                        if isinstance(val, str) and val.strip():
                                            aliases.append(val.strip())
                                m_aid = _AGENT_ID_FROM_RESULT_RE.search(res_text)
                                if m_aid:
                                    aliases.append(m_aid.group(1).strip())
                                m_aname = _AGENT_NAME_FROM_RESULT_RE.search(res_text)
                                if m_aname:
                                    aliases.append(m_aname.group(1).strip())
                                for alias in aliases:
                                    self._agent_id_to_call[alias] = call_id
                            else:
                                s_ev = self._complete_subagent(
                                    call_id,
                                    ts=ts,
                                    status="failed" if is_err else "completed",
                                    rec_uuid=rec_uuid or call_id,
                                    fallback_dur=dur,
                                    subkey=call_id,
                                )
                                if s_ev is not None:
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
                        elif "<teammate-message" in t:
                            out.extend(self._emit_teammate_shutdowns(t, ts, rec_uuid))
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

            # "<synthetic>" marks messages Claude Code generated locally.
            model = msg.get("model")
            if isinstance(model, str) and model not in ("", "<synthetic>", self._model):
                if self._model is not None:
                    out.append({
                        "event_id": _deterministic_event_id(rec_uuid or msg_id, "model.changed"),
                        "kind": "model.changed",
                        "source": "claude",
                        "ts": ts,
                        "data": {"from": self._model, "to": model, "source": "claude"},
                    })
                self._model = model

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
                                sub_call_id = self._agent_id_to_call.get(stop_tid) or (
                                    stop_tid if stop_tid in self._agent_calls else ""
                                )
                                if sub_call_id:
                                    s_ev = self._complete_subagent(
                                        sub_call_id,
                                        ts=ts,
                                        status="stopped",
                                        rec_uuid=rec_uuid or call_id or stop_tid,
                                        detail="stopped by TaskStop",
                                        agent_id=stop_tid,
                                        subkey=f"{sub_call_id}:stop",
                                    )
                                    if s_ev is not None:
                                        out.append(s_ev)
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
                            sub_name = str(raw_input.get("name") or "").strip()
                            sub_desc = str(raw_input.get("description") or "")[:200]
                            self._agent_calls[call_id] = (sub_type, ts)
                            if sub_name:
                                self._agent_id_to_call[sub_name] = call_id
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
    tracked_session_id: str | None = (
        (os.environ.get("CM_SESSION_ID") or os.environ.get("CLAUDE_CODE_SESSION_ID") or "").strip()
        or None
    )
    fresh_session = False

    while True:
        try:
            client = runtime.client
            if client is None:
                return

            live_meta = await asyncio.to_thread(read_live_claude_session)
            live_sid = (
                str(live_meta.get("sessionId") or "").strip()
                if isinstance(live_meta, Mapping)
                else ""
            ) or None
            if live_sid:
                if tracked_session_id is None:
                    tracked_session_id = live_sid
                elif live_sid != tracked_session_id:
                    logger.info(
                        "detected Claude Code session rotation (%s -> %s); registering new agent",
                        tracked_session_id,
                        live_sid,
                    )
                    tracked_session_id = live_sid
                    tailer = None
                    last_path = None
                    last_sent_status = None
                    last_gen = -1
                    fresh_session = True
                    rotate = getattr(client, "rotate_session", None)
                    if callable(rotate):
                        await rotate(live_sid)
                    await asyncio.sleep(0.2)
                    continue

            if client.connected:
                # Wait until the rotation reconnect has been welcomed (the
                # client clears agent_id on rotate) so new transcript events
                # are never posted to the retired agent.
                cur_client_sid = getattr(client, "session_id", None) or getattr(client, "_session_id", None)
                if fresh_session and not getattr(client, "agent_id", None):
                    await asyncio.sleep(0.2)
                    continue

                gen = getattr(client, "connection_generation", 0)
                if gen != last_gen:
                    last_gen = gen
                    last_sent_status = None

                agent_id = getattr(client, "agent_id", None)
                client_ident = getattr(client, "identity", None)
                ident = client_ident or runtime.identity
                address = ident.address if ident else None
                token = (
                    getattr(client, "_token", None)
                    or getattr(client, "token", None)
                    or os.environ.get("CM_TOKEN", "")
                )
                session_id = (
                    live_sid
                    or cur_client_sid
                    or getattr(client, "session", None)
                    or os.environ.get("CLAUDE_CODE_SESSION_ID")
                )
                cwd = (ident.cwd if ident and ident.cwd else None) or os.getcwd()

                path = find_transcript_path(
                    session_id,
                    # After a /clear rotation the new transcript may not exist
                    # yet; the cwd "newest file" fallback would pick the retired
                    # session's transcript and replay it under the new agent.
                    None if fresh_session else cwd,
                    started_at=started_at,
                )
                if path is not None and path != last_path:
                    last_path = path
                    tailer = TranscriptTailer(
                        path,
                        initial_tail_bytes=0 if fresh_session else INITIAL_TAIL_BYTES,
                    )
                    fresh_session = False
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
