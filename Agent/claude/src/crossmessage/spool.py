"""File-based spool bridging the MCP server and Claude Code hooks.

Layout::

    <spool>/pending/<msg-id>.json    full envelope, written atomically
    <spool>/pushed/<msg-id>          marker: an inbox-socket push is in flight
    <spool>/consumed/<msg-id>.json   full envelope copy: "processed by the model"
    <spool>/status                   requested presence ("idle"/"busy")

Older adapters wrote ``consumed/<msg-id>`` as an empty marker.  Those are still
recognized (as "no metadata") and migrated on the next consume.

The MCP server writes incoming envelopes to ``pending/``.  When the session's
inbox socket is available it marks the message in ``pushed/`` and posts it
directly (active push); the hook skips marked messages so a prompt cannot show
the same envelope twice.  Without a push, a ``UserPromptSubmit`` hook reads and
prints pending messages, then moves them to ``consumed/``.  The MCP server's
poller turns ``consumed/`` markers into ``ack`` frames.  Both processes must use
the same ``CM_SPOOL_DIR`` (or the same identity plus default location).
"""

from __future__ import annotations

import json
import logging
import os
import uuid
from pathlib import Path
from typing import Any, Iterable, Mapping

from .protocol import CrossMessageError, Identity, validate_message_id

logger = logging.getLogger(__name__)


def atomic_write_bytes(path: Path, data: bytes) -> None:
    """Write ``data`` to ``path`` via a sibling temp file and ``os.replace``."""

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    try:
        with open(tmp, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass


def default_spool_dir(identity: Identity, env: Mapping[str, str] | None = None) -> Path:
    """Resolve the shared spool directory for an identity.

    ``CM_SPOOL_DIR`` wins when set.  Otherwise the path is
    ``~/.crossmessage/spool/<machine>/<harness>/<agent>``.  The MCP server and
    hooks must be launched with the same environment (or at least the same
    ``CM_SPOOL_DIR``) for the bridge to work.
    """

    env = os.environ if env is None else env
    override = env.get("CM_SPOOL_DIR")
    if override:
        return Path(override).expanduser()
    return (
        Path.home()
        / ".crossmessage"
        / "spool"
        / identity.machine
        / identity.harness
        / identity.name
    )


class Spool:
    """Atomic, UUID-addressed spool storage."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root).expanduser()
        self.pending_dir = self.root / "pending"
        self.pushed_dir = self.root / "pushed"
        self.consumed_dir = self.root / "consumed"
        self.status_path = self.root / "status"
        self.pending_dir.mkdir(parents=True, exist_ok=True)
        self.pushed_dir.mkdir(parents=True, exist_ok=True)
        self.consumed_dir.mkdir(parents=True, exist_ok=True)

    # -- paths ---------------------------------------------------------

    def pending_path(self, message_id: str) -> Path:
        return self.pending_dir / f"{validate_message_id(message_id)}.json"

    def pushed_path(self, message_id: str) -> Path:
        return self.pushed_dir / validate_message_id(message_id)

    def consumed_path(self, message_id: str) -> Path:
        return self.consumed_dir / f"{validate_message_id(message_id)}.json"

    def _legacy_consumed_path(self, message_id: str) -> Path:
        return self.consumed_dir / validate_message_id(message_id)

    def is_pending(self, message_id: str) -> bool:
        return self.pending_path(message_id).is_file()

    def is_consumed(self, message_id: str) -> bool:
        return (
            self.consumed_path(message_id).is_file()
            or self._legacy_consumed_path(message_id).is_file()
        )

    def is_pushed(self, message_id: str) -> bool:
        """True while an inbox-socket push owns this message.

        The hook must skip these ids: the MCP server is delivering them
        actively, and a prompt arriving during that window would otherwise
        inject a duplicate.
        """

        return self.pushed_path(message_id).is_file()

    def mark_pushed(self, message_id: str) -> None:
        atomic_write_bytes(self.pushed_path(message_id), b"")

    def unmark_pushed(self, message_id: str) -> None:
        try:
            self.pushed_path(message_id).unlink()
        except FileNotFoundError:
            pass

    # -- pending -------------------------------------------------------

    def write_pending(self, envelope: Mapping[str, Any]) -> bool:
        """Store an envelope unless it is already pending or consumed.

        Returns ``True`` when a new file was written.  The hub may replay a
        message after a reconnect; deduplicating on the envelope id here keeps
        the hook from showing it twice.
        """

        message_id = validate_message_id(envelope.get("id"))
        if self.is_pending(message_id) or self.is_consumed(message_id):
            return False
        data = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        pending = self.pending_path(message_id)
        atomic_write_bytes(pending, data)
        if self.is_consumed(message_id):
            # A hook may have consumed the id between the check above and the
            # write.  Do not resurrect a processed message.
            try:
                pending.unlink()
            except FileNotFoundError:
                pass
            return False
        return True

    def pending_ids(self) -> list[str]:
        """Ids of pending messages that contain a readable, matching envelope.

        Corrupt or mismatched files are ignored (and left on disk): one bad
        spool file must not inflate the inbox or break a prompt.
        """

        return [message_id for message_id, _ in self.read_pending()]

    def read_pending(self, limit: int | None = None) -> list[tuple[str, dict[str, Any]]]:
        """Read pending envelopes in sent order, up to ``limit``.

        Corrupt or unreadable files are skipped rather than raised, so one bad
        spool file cannot break a user prompt.
        """

        entries: list[tuple[int, str, dict[str, Any]]] = []
        for path in self.pending_dir.glob("*.json"):
            try:
                message_id = validate_message_id(path.stem)
                envelope = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError, CrossMessageError):
                continue
            if not isinstance(envelope, dict):
                continue
            if envelope.get("id") != message_id:
                # The filename is authoritative for the path; a mismatched
                # payload id is treated as corrupt rather than trusted.
                continue
            sent_at = envelope.get("sent_at")
            order = sent_at if isinstance(sent_at, int) and not isinstance(sent_at, bool) else 0
            entries.append((order, message_id, envelope))
        entries.sort(key=lambda item: (item[0], item[1]))
        if limit is not None and limit >= 0:
            entries = entries[:limit]
        return [(message_id, envelope) for _, message_id, envelope in entries]

    def consume(self, message_ids: Iterable[str]) -> list[str]:
        """Move messages to ``consumed/``, carrying the envelope with them.

        ``os.replace`` atomically moves ``pending/<id>.json`` to
        ``consumed/<id>.json`` so the routing metadata survives a process
        restart.  Repeating a consume is idempotent.  Ids that are not valid
        UUIDs cause :class:`CrossMessageError` before any file is touched.
        """

        canonical = [validate_message_id(item) for item in message_ids]
        moved: list[str] = []
        for message_id in canonical:
            pending = self.pending_path(message_id)
            marker = self.consumed_path(message_id)
            try:
                os.replace(pending, marker)
            except FileNotFoundError:
                legacy = self._legacy_consumed_path(message_id)
                if legacy.is_file() and not marker.exists():
                    try:
                        os.replace(legacy, marker)
                    except FileNotFoundError:
                        pass
                    except OSError as exc:
                        logger.warning(
                            "cannot migrate legacy consumed marker %s: %s",
                            message_id,
                            exc,
                        )
                if not marker.exists():
                    # Acknowledge-only flows (cm_ack, acking an already
                    # consumed id) have no envelope to persist.
                    try:
                        atomic_write_bytes(marker, b"")
                    except OSError as exc:
                        logger.warning(
                            "cannot create consumed marker %s: %s", message_id, exc
                        )
                        continue
            except OSError as exc:
                # Windows sharing violations and similar transient failures
                # must not leave both pending/<id>.json and consumed/<id>.json
                # present.  Leave the message pending so it can be retried.
                logger.warning(
                    "cannot move message %s to consumed (%s); leaving it pending",
                    message_id,
                    exc,
                )
                continue
            moved.append(message_id)
            self.unmark_pushed(message_id)
        return moved

    # -- consumed ------------------------------------------------------

    def consumed_ids(self) -> list[str]:
        ids: set[str] = set()
        for path in self.consumed_dir.iterdir():
            if not path.is_file():
                continue
            name = path.name
            candidate = name[: -len(".json")] if name.endswith(".json") else name
            try:
                ids.add(validate_message_id(candidate))
            except CrossMessageError:
                continue
        return sorted(ids)

    def read_consumed(self, message_id: str) -> dict[str, Any] | None:
        """Return the envelope stored with a consumed marker, if any.

        Empty legacy markers and unreadable/mismatched payloads return
        ``None`` (the caller falls back to an id-only ack).
        """

        canonical = validate_message_id(message_id)
        path = self.consumed_path(canonical)
        if not path.is_file():
            path = self._legacy_consumed_path(canonical)
        try:
            raw = path.read_bytes()
        except OSError:
            return None
        if not raw.strip():
            return None
        try:
            envelope = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return None
        if not isinstance(envelope, dict):
            return None
        try:
            if validate_message_id(envelope.get("id")) != canonical:
                return None
        except CrossMessageError:
            return None
        return envelope

    def consumed_mtime(self, message_id: str) -> float | None:
        for path in (self.consumed_path(message_id), self._legacy_consumed_path(message_id)):
            try:
                return path.stat().st_mtime
            except OSError:
                continue
        return None

    def remove_consumed(self, message_ids: Iterable[str]) -> None:
        for message_id in message_ids:
            for path in (self.consumed_path(message_id), self._legacy_consumed_path(message_id)):
                try:
                    path.unlink()
                except FileNotFoundError:
                    pass

    # -- status --------------------------------------------------------

    def write_status(self, status: str) -> None:
        if status not in {"idle", "busy"}:
            raise CrossMessageError("invalid_status", "status must be idle or busy")
        atomic_write_bytes(self.status_path, status.encode("ascii"))

    def read_status(self) -> str | None:
        try:
            value = self.status_path.read_text(encoding="ascii").strip()
        except (FileNotFoundError, OSError, UnicodeDecodeError):
            return None
        return value or None

    def clear_status(self) -> None:
        try:
            self.status_path.unlink()
        except FileNotFoundError:
            pass

    # -- misc ----------------------------------------------------------

    def pending_count(self) -> int:
        return len(self.pending_ids())

    def consumed_count(self) -> int:
        return len(self.consumed_ids())
