"""Small operator CLI for the CrossMessage Claude Code adapter.

Examples::

    crossmessage agents
    crossmessage send workstation-01/claude-code/builder "hello"
    crossmessage send id:<agent-uuid> "hello"      # also delivers while offline
    crossmessage send room:build "build is green" --kind notice
    crossmessage inbox --json
    crossmessage room join build
    crossmessage send-file ./patch.diff workstation-01/claude-code/builder
    crossmessage fetch-file <sha256> ./patch.diff

The CLI is a convenience layer; Claude Code itself uses the MCP server and the
hooks.  It never prints the hub token.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any

from .client import HubClient
from .protocol import (
    CrossMessageError,
    codecs_from_env,
    format_envelope,
    hub_from_env,
    identity_from_env,
    protocol_from_env,
    requested_role_from_env,
    rooms_from_env,
    session_id_from_env,
    token_from_env,
    validate_message_id,
    validate_room_name,
    validate_status,
)
from .spool import Spool, default_spool_dir


def _make_client() -> HubClient:
    token = token_from_env()
    if not token:
        raise CrossMessageError("config", "CM_TOKEN is not set")
    identity = identity_from_env()
    protocol = protocol_from_env()
    return HubClient(
        hub_from_env(),
        token,
        identity,
        protocol=protocol,
        requested_role=requested_role_from_env(),
        session=session_id_from_env(),
        session_secret=os.environ.get("CM_SESSION_SECRET") or None,
        codecs=codecs_from_env(protocol=protocol),
        rooms=rooms_from_env(),
    )


async def _connected(client: HubClient, timeout: float = 10.0) -> HubClient:
    await client.start()
    await client.wait_connected(timeout)
    return client


def _spool() -> Spool:
    return Spool(default_spool_dir(identity_from_env()))


def _print_json(payload: Any) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2))


async def _cmd_agents(args: argparse.Namespace) -> int:
    client = _make_client()
    try:
        await _connected(client)
        agents = client.list_agents(args.filter)
        _print_json({"count": len(agents), "agents": agents})
    finally:
        await client.close()
    return 0


async def _cmd_whoami(args: argparse.Namespace) -> int:
    client = _make_client()
    try:
        try:
            await _connected(client, timeout=3.0)
        except CrossMessageError:
            pass
        info = client.whoami()
        info["spool_dir"] = str(_spool().root)
        _print_json(info)
    finally:
        await client.close()
    return 0


async def _cmd_send(args: argparse.Namespace) -> int:
    client = _make_client()
    try:
        await _connected(client)
        await client.send(
            args.to,
            args.message,
            kind=args.kind,
            thread_id=args.thread_id or None,
            reply_to=args.reply_to or None,
            ack_required=not args.no_ack,
        )
        print("sent")
    finally:
        await client.close()
    return 0


async def _cmd_inbox(args: argparse.Namespace) -> int:
    spool = _spool()
    entries = spool.read_pending(limit=args.limit)
    if args.json:
        _print_json(
            {
                "count": len(entries),
                "messages": [envelope for _, envelope in entries],
            }
        )
    else:
        for _, envelope in entries:
            print(format_envelope(envelope))
    if args.consume:
        spool.consume([message_id for message_id, _ in entries])
        print(
            f"consumed {len(entries)} message(s); the MCP poller will ack them",
            file=sys.stderr,
        )
    return 0


async def _cmd_ack(args: argparse.Namespace) -> int:
    ids = [validate_message_id(value) for value in args.ids]
    if not ids:
        raise CrossMessageError("invalid_argument", "no message ids supplied")
    spool = _spool()
    spool.consume(ids)
    _print_json({"status": "queued", "ids": ids})
    return 0


async def _cmd_room(args: argparse.Namespace) -> int:
    client = _make_client()
    try:
        await _connected(client)
        validate_room_name(args.name)
        response = await client.room(args.action, args.name)
        _print_json(response)
    finally:
        await client.close()
    return 0


async def _cmd_status(args: argparse.Namespace) -> int:
    validate_status(args.status)
    spool = _spool()
    try:
        spool.write_status(args.status)
    except OSError:
        pass
    client = _make_client()
    try:
        await _connected(client)
        await client.set_status(args.status)
        print(f"status: {args.status}")
    finally:
        await client.close()
    return 0


async def _cmd_send_file(args: argparse.Namespace) -> int:
    client = _make_client()
    try:
        await _connected(client)
        result = await client.send_file(args.path, args.to)
        _print_json(
            {
                "status": "sent",
                "to": args.to,
                "path": str(Path(args.path).expanduser().resolve()),
                "file": result.get("file"),
            }
        )
    finally:
        await client.close()
    return 0


async def _cmd_fetch_file(args: argparse.Namespace) -> int:
    client = _make_client()
    try:
        saved = await client.download_file(args.file_id, args.out)
        print(str(saved))
    finally:
        await client.close()
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="crossmessage",
        description="Operator CLI for the CrossMessage Claude Code adapter.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    agents = sub.add_parser("agents", help="list known agents")
    agents.add_argument("--filter", default="", help="case-insensitive substring filter")
    agents.set_defaults(func=_cmd_agents)

    whoami = sub.add_parser("whoami", help="show this agent's identity")
    whoami.set_defaults(func=_cmd_whoami)

    send = sub.add_parser("send", help="send a text message")
    send.add_argument("to", help="machine/harness/name, id:<uuid>, room:<name>, or broadcast")
    send.add_argument("message")
    send.add_argument("--kind", default="text", choices=["text", "task", "result", "notice"])
    send.add_argument("--thread-id", default="")
    send.add_argument("--reply-to", default="")
    send.add_argument("--no-ack", action="store_true", help="ephemeral direct message")
    send.set_defaults(func=_cmd_send)

    inbox = sub.add_parser("inbox", help="read the local spool")
    inbox.add_argument("--limit", type=int, default=20)
    inbox.add_argument("--json", action="store_true", help="print envelopes as JSON")
    inbox.add_argument(
        "--consume",
        action="store_true",
        help="mark the shown messages consumed so the MCP poller acks them",
    )
    inbox.set_defaults(func=_cmd_inbox)

    ack = sub.add_parser("ack", help="mark message ids consumed")
    ack.add_argument("ids", nargs="+")
    ack.set_defaults(func=_cmd_ack)

    room = sub.add_parser("room", help="join, leave, or list a room")
    room.add_argument("action", choices=["join", "leave", "list"])
    room.add_argument("name")
    room.set_defaults(func=_cmd_room)

    status = sub.add_parser("status", help="set presence")
    status.add_argument("status", choices=["idle", "busy"])
    status.set_defaults(func=_cmd_status)

    send_file = sub.add_parser("send-file", help="upload and send a file")
    send_file.add_argument("path")
    send_file.add_argument("to")
    send_file.set_defaults(func=_cmd_send_file)

    fetch_file = sub.add_parser("fetch-file", help="download a file by sha256 id")
    fetch_file.add_argument("file_id")
    fetch_file.add_argument("out")
    fetch_file.set_defaults(func=_cmd_fetch_file)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        return asyncio.run(args.func(args))
    except CrossMessageError as exc:
        print(f"error: {exc.code}: {exc.message}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
