"""Push peer messages into a running Claude Code session.

Claude Code binds a per-session inbox socket and exports its path and a
per-session token to child processes (including this MCP server):

* ``CLAUDE_CODE_MESSAGING_SOCKET`` — a Unix domain socket on macOS/Linux, or a
  named pipe (``\\\\.\\pipe\\...``) on Windows.
* ``CLAUDE_CODE_MESSAGING_TOKEN`` — the auth token that socket requires.

Posting two newline-delimited JSON frames delivers a user message into the
session; when the session is idle, Claude Code starts a new turn for it.  This
is the same transport Claude Code uses for native cross-session messages.

The frame contract is a Claude Code internal interface, not a stable public
protocol, so delivery is best effort: the spool remains authoritative and the
``UserPromptSubmit`` hook is the fallback when a push cannot be delivered.

Delivery is confirmed only as far as the write: if the session's inbound policy
holds or refuses peer messages, Claude Code may defer or drop the message even
though the push itself succeeded.
"""

from __future__ import annotations

import json
import logging
import os
import socket
from dataclasses import dataclass
from typing import Mapping

logger = logging.getLogger("crossmessage.inbox")

MAX_PUSH_BYTES = 8192
TRUNCATION_SUFFIX = "\n[message truncated to fit the push context budget]"

_ENV_SOCKET = "CLAUDE_CODE_MESSAGING_SOCKET"
_ENV_TOKEN = "CLAUDE_CODE_MESSAGING_TOKEN"


class InboxSocketError(Exception):
    """A push could not be delivered to the session's inbox socket."""


def _truncate_utf8(text: str, max_bytes: int) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", "ignore")


@dataclass(frozen=True)
class InboxSocket:
    """The current Claude Code session's inbox socket and auth token."""

    path: str
    token: str

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> InboxSocket | None:
        """Return the session inbox socket, or ``None`` when it is unavailable."""

        env = os.environ if env is None else env
        path = str(env.get(_ENV_SOCKET, "") or "").strip()
        token = str(env.get(_ENV_TOKEN, "") or "").strip()
        if not path or not token:
            return None
        return cls(path=path, token=token)

    @property
    def is_windows_pipe(self) -> bool:
        return os.name == "nt" or self.path.startswith("\\\\.\\pipe\\")

    def frames(self, content: str) -> bytes:
        """Encode the auth line and the user-message line.

        Claude Code closes a connection that sends no complete line within a
        short deadline, so both frames are written together.
        """

        body = _truncate_utf8(
            content,
            max(MAX_PUSH_BYTES - len(TRUNCATION_SUFFIX.encode("utf-8")), 0),
        )
        if len(body.encode("utf-8")) < len(content.encode("utf-8")):
            body += TRUNCATION_SUFFIX
        auth = json.dumps(
            {"type": "auth", "token": self.token},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        user = json.dumps(
            {"type": "user", "message": {"role": "user", "content": body}},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        return f"{auth}\n{user}\n".encode("utf-8")

    def send(self, content: str, timeout: float = 5.0) -> None:
        """Deliver ``content`` to the session, raising on failure.

        Never log ``self.token``; callers only ever see the exception message.
        """

        payload = self.frames(content)
        if self.is_windows_pipe:
            _send_named_pipe(self.path, payload, timeout)
        else:
            _send_unix_socket(self.path, payload, timeout)


def _send_unix_socket(path: str, payload: bytes, timeout: float) -> None:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
            conn.settimeout(timeout)
            conn.connect(path)
            conn.sendall(payload)
            # Half-close so the server sees a complete stream even if it waits
            # for EOF before parsing.
            conn.shutdown(socket.SHUT_WR)
    except (OSError, ValueError) as exc:
        raise InboxSocketError(f"cannot push to {path}: {exc}") from exc


def _send_named_pipe(path: str, payload: bytes, timeout: float) -> None:
    # ``open`` on a named pipe blocks until the server accepts the connection;
    # callers run this in a worker thread and enforce ``timeout`` there.
    try:
        with open(path, "r+b", buffering=0) as handle:
            handle.write(payload)
            handle.flush()
    except OSError as exc:
        raise InboxSocketError(f"cannot push to {path}: {exc}") from exc
