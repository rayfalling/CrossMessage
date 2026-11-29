"""Tests for the Claude Code inbox-socket push transport."""

from __future__ import annotations

import json
import os
import socket
import threading
import uuid
from pathlib import Path

import pytest

from crossmessage.inbox_socket import (
    MAX_PUSH_BYTES,
    TRUNCATION_SUFFIX,
    InboxSocket,
    InboxSocketError,
)


def test_from_env_requires_socket_and_token(monkeypatch) -> None:
    assert InboxSocket.from_env({}) is None
    assert InboxSocket.from_env({"CLAUDE_CODE_MESSAGING_SOCKET": "/tmp/x"}) is None
    assert InboxSocket.from_env({"CLAUDE_CODE_MESSAGING_TOKEN": "t"}) is None
    socket_env = {
        "CLAUDE_CODE_MESSAGING_SOCKET": "/tmp/cc-msg-test",
        "CLAUDE_CODE_MESSAGING_TOKEN": "secret",
    }
    inbox = InboxSocket.from_env(socket_env)
    assert inbox is not None
    assert inbox.path == "/tmp/cc-msg-test"
    assert inbox.token == "secret"


def test_frames_are_auth_then_user_message() -> None:
    inbox = InboxSocket(path="/tmp/unused", token="tok")
    payload = inbox.frames('hello "peer"').decode("utf-8")
    lines = payload.splitlines()
    assert len(lines) == 2
    auth = json.loads(lines[0])
    user = json.loads(lines[1])
    assert auth == {"type": "auth", "token": "tok"}
    assert user == {
        "type": "user",
        "message": {"role": "user", "content": 'hello "peer"'},
    }


def test_frames_truncate_to_budget() -> None:
    inbox = InboxSocket(path="/tmp/unused", token="tok")
    content = "x" * (MAX_PUSH_BYTES * 2)
    user = json.loads(inbox.frames(content).decode("utf-8").splitlines()[1])
    body = user["message"]["content"]
    assert body.endswith(TRUNCATION_SUFFIX)
    assert len(body.encode("utf-8")) <= MAX_PUSH_BYTES


@pytest.mark.skipif(os.name == "nt", reason="Unix domain sockets only")
def test_send_to_unix_socket(tmp_path: Path) -> None:
    path = str(tmp_path / "inbox.sock")
    received: list[bytes] = []
    ready = threading.Event()

    def serve() -> None:
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            server.bind(path)
            server.listen(1)
            ready.set()
            conn, _ = server.accept()
            with conn:
                chunks = []
                while True:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
                received.append(b"".join(chunks))
        finally:
            server.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    assert ready.wait(5)

    InboxSocket(path=path, token="tok").send("pushed-content", timeout=5)
    thread.join(5)
    assert received
    lines = received[0].decode("utf-8").splitlines()
    assert json.loads(lines[0])["type"] == "auth"
    assert json.loads(lines[1])["message"]["content"] == "pushed-content"


@pytest.mark.skipif(os.name != "nt", reason="Windows named pipe only")
def test_send_to_windows_named_pipe() -> None:
    win32pipe = pytest.importorskip("win32pipe")
    win32file = pytest.importorskip("win32file")

    name = rf"\\.\pipe\cm-test-{uuid.uuid4().hex}"
    received: list[bytes] = []
    ready = threading.Event()

    def serve() -> None:
        pywintypes = pytest.importorskip("pywintypes")
        handle = win32pipe.CreateNamedPipe(
            name,
            win32pipe.PIPE_ACCESS_DUPLEX,
            win32pipe.PIPE_TYPE_BYTE | win32pipe.PIPE_WAIT,
            1,
            65536,
            65536,
            0,
            None,
        )
        chunks: list[bytes] = []
        try:
            ready.set()
            win32pipe.ConnectNamedPipe(handle, None)
            while True:
                try:
                    _, chunk = win32file.ReadFile(handle, 65536)
                except pywintypes.error as exc:
                    # The client writes and closes at once; Windows reports
                    # BROKEN_PIPE instead of a zero-length read.
                    if exc.winerror in (109, 232):
                        break
                    raise
                if not chunk:
                    break
                chunks.append(chunk)
        finally:
            received.append(b"".join(chunks))
            win32file.CloseHandle(handle)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    assert ready.wait(5)

    InboxSocket(path=name, token="tok").send("pipe-content", timeout=5)
    thread.join(5)
    assert received
    lines = received[0].decode("utf-8").splitlines()
    assert json.loads(lines[0])["type"] == "auth"
    assert json.loads(lines[1])["message"]["content"] == "pipe-content"


@pytest.mark.skipif(os.name == "nt", reason="Unix domain sockets only")
def test_send_reports_missing_socket(tmp_path: Path) -> None:
    inbox = InboxSocket(path=str(tmp_path / "missing.sock"), token="tok")
    with pytest.raises(InboxSocketError):
        inbox.send("content", timeout=0.5)
