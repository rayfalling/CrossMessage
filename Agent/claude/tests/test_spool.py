"""Tests for the MCP/hook spool bridge."""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path

import pytest

from crossmessage.protocol import CrossMessageError, Identity
from crossmessage.spool import Spool, atomic_write_bytes, default_spool_dir


def _envelope(text: str = "hello", *, sent_at: int = 1, kind: str = "text") -> dict:
    return {
        "id": str(uuid.uuid4()),
        "seq": 1,
        "from": "m/h/n",
        "from_id": str(uuid.uuid4()),
        "to": {"kind": "agent", "id": str(uuid.uuid4())},
        "kind": kind,
        "thread_id": None,
        "reply_to": None,
        "sent_at": sent_at,
        "expires_at": None,
        "ack_required": True,
        "body": {"text": text},
    }


def test_atomic_write_leaves_no_temp_files(tmp_path: Path) -> None:
    target = tmp_path / "nested" / "file.json"
    atomic_write_bytes(target, b"first")
    atomic_write_bytes(target, b"second")
    assert target.read_bytes() == b"second"
    assert [p.name for p in target.parent.iterdir()] == ["file.json"]


def test_write_pending_and_dedupe(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope()

    assert spool.write_pending(envelope) is True
    assert spool.is_pending(envelope["id"]) is True
    assert spool.pending_count() == 1

    # A replay of the same id must not create a second copy or change content.
    assert spool.write_pending(envelope) is False
    assert spool.pending_count() == 1

    spool.consume([envelope["id"]])
    assert spool.is_pending(envelope["id"]) is False
    assert spool.is_consumed(envelope["id"]) is True
    marker = json.loads(spool.consumed_path(envelope["id"]).read_text(encoding="utf-8"))
    assert marker["id"] == envelope["id"]
    assert marker["body"] == {"text": "hello"}
    assert spool.read_consumed(envelope["id"]) == envelope

    # Already-consumed messages are not re-spooled.
    assert spool.write_pending(envelope) is False


def test_read_pending_is_sent_order_and_skips_corrupt(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    later = _envelope("later", sent_at=200)
    earlier = _envelope("earlier", sent_at=100)
    spool.write_pending(later)
    spool.write_pending(earlier)
    (spool.pending_dir / "not-a-uuid.json").write_text("{}", encoding="utf-8")

    entries = spool.read_pending()
    assert [envelope["body"]["text"] for _, envelope in entries] == ["earlier", "later"]
    assert [message_id for message_id, _ in entries] == [earlier["id"], later["id"]]

    limited = spool.read_pending(limit=1)
    assert len(limited) == 1
    assert limited[0][0] == earlier["id"]


def test_corrupt_json_is_skipped(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    message_id = str(uuid.uuid4())
    (spool.pending_dir / f"{message_id}.json").write_text("{not json", encoding="utf-8")
    assert spool.read_pending() == []
    assert spool.pending_ids() == []
    assert spool.pending_count() == 0


def test_consume_os_error_leaves_message_pending(tmp_path: Path, monkeypatch) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope("retry-me")
    spool.write_pending(envelope)

    def fail_replace(*args, **kwargs):
        raise PermissionError("simulated sharing violation")

    monkeypatch.setattr("crossmessage.spool.os.replace", fail_replace)

    assert spool.consume([envelope["id"]]) == []
    assert spool.is_pending(envelope["id"]) is True
    assert spool.consumed_path(envelope["id"]).exists() is False


def test_unsafe_ids_are_rejected(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    for bad in ("../../etc/passwd", "..\\..\\boot.ini", "not-a-uuid", ""):
        with pytest.raises(CrossMessageError):
            spool.write_pending({"id": bad})
        with pytest.raises(CrossMessageError):
            spool.consume([bad])
    assert list(spool.pending_dir.iterdir()) == []
    assert list(spool.consumed_dir.iterdir()) == []


def test_consume_is_idempotent_and_removes_markers(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope()
    spool.write_pending(envelope)
    assert spool.consume([envelope["id"]]) == [envelope["id"]]
    assert spool.consume([envelope["id"]]) == [envelope["id"]]
    assert spool.consumed_ids() == [envelope["id"]]
    spool.remove_consumed([envelope["id"]])
    assert spool.consumed_ids() == []
    # Removing a missing marker is harmless.
    spool.remove_consumed([envelope["id"]])


def test_status_round_trip(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    assert spool.read_status() is None
    spool.write_status("busy")
    assert spool.read_status() == "busy"
    spool.write_status("idle")
    assert spool.read_status() == "idle"
    spool.clear_status()
    assert spool.read_status() is None
    with pytest.raises(CrossMessageError):
        spool.write_status("away")


def test_default_spool_dir_layout_and_override(tmp_path: Path) -> None:
    identity = Identity("machine", "claude-code", "agent")
    path = default_spool_dir(identity, {})
    assert path.name == "agent"
    assert path.parent.name == "claude-code"
    assert path.parent.parent.name == "machine"
    assert ".crossmessage" in path.parts

    override = default_spool_dir(identity, {"CM_SPOOL_DIR": str(tmp_path / "custom")})
    assert override == tmp_path / "custom"


def test_spool_dirs_created(tmp_path: Path) -> None:
    root = tmp_path / "a" / "b"
    spool = Spool(root)
    assert (root / "pending").is_dir()
    assert (root / "pushed").is_dir()
    assert (root / "consumed").is_dir()
    assert os.access(spool.pending_dir, os.W_OK)


def test_pushed_marker_round_trip_and_consume_cleanup(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope()
    spool.write_pending(envelope)

    assert spool.is_pushed(envelope["id"]) is False
    spool.mark_pushed(envelope["id"])
    assert spool.is_pushed(envelope["id"]) is True
    assert spool.is_pending(envelope["id"]) is True

    spool.unmark_pushed(envelope["id"])
    assert spool.is_pushed(envelope["id"]) is False

    spool.mark_pushed(envelope["id"])
    spool.consume([envelope["id"]])
    assert spool.is_pushed(envelope["id"]) is False
    assert spool.is_consumed(envelope["id"]) is True

    # Unmarking a missing marker is harmless.
    spool.unmark_pushed(envelope["id"])


def test_pending_payload_id_must_match_filename(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    filename_id = str(uuid.uuid4())
    payload = json.dumps({"id": str(uuid.uuid4()), "body": {"text": "x"}})
    (spool.pending_dir / f"{filename_id}.json").write_text(payload, encoding="utf-8")
    assert spool.read_pending() == []


def test_consume_persists_envelope_and_handles_legacy_markers(tmp_path: Path) -> None:
    spool = Spool(tmp_path / "spool")
    envelope = _envelope("carried")
    envelope["to"] = {"kind": "room", "name": "build"}
    envelope["seq"] = 9
    spool.write_pending(envelope)
    spool.consume([envelope["id"]])

    assert spool.consumed_path(envelope["id"]).suffix == ".json"
    stored = spool.read_consumed(envelope["id"])
    assert stored is not None
    assert stored["to"] == {"kind": "room", "name": "build"}
    assert stored["seq"] == 9

    # An ack-only id has no envelope to carry; the marker is empty and is
    # treated as "no metadata".
    ack_only = str(uuid.uuid4())
    spool.consume([ack_only])
    assert spool.consumed_path(ack_only).read_bytes() == b""
    assert spool.read_consumed(ack_only) is None

    # Legacy markers without .json are recognized and can be removed.
    legacy = str(uuid.uuid4())
    (spool.consumed_dir / legacy).write_bytes(b"")
    assert spool.is_consumed(legacy) is True
    assert spool.read_consumed(legacy) is None
    assert legacy in spool.consumed_ids()
    spool.remove_consumed([legacy])
    assert spool.is_consumed(legacy) is False
