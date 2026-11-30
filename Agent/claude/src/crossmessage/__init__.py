"""CrossMessage adapter for Claude Code.

This package provides:

* :mod:`crossmessage.protocol` — protocol v1/v2 framing and validation helpers
* :mod:`crossmessage.client` — async hub client (WebSocket + HTTP file plane)
* :mod:`crossmessage.spool` — file-based bridge between the MCP server and hooks
* :mod:`crossmessage.mcp_server` — MCP tools exposed to Claude Code
* :mod:`crossmessage.hooks` — ``UserPromptSubmit`` and ``Stop`` hooks
* :mod:`crossmessage.cli` — small operator CLI
"""

from __future__ import annotations

__version__ = "0.1.0"

from .protocol import (  # noqa: E402 - re-export after version
    CrossMessageError,
    Identity,
    PROTOCOL_VERSION,
    build_ack,
    build_hello,
    build_ping,
    build_room,
    build_send,
    build_status,
    format_envelope,
    parse_target,
    validate_address,
    validate_room_name,
)

__all__ = [
    "__version__",
    "CrossMessageError",
    "Identity",
    "PROTOCOL_VERSION",
    "build_ack",
    "build_hello",
    "build_ping",
    "build_room",
    "build_send",
    "build_status",
    "format_envelope",
    "parse_target",
    "validate_address",
    "validate_room_name",
]
