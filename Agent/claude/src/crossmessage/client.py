"""Async CrossMessage hub client for the Claude Code adapter.

The client owns one WebSocket control connection, a presence cache, a heartbeat
loop, and reconnect-with-backoff.  File transfer uses the hub's HTTP plane with
stdlib ``urllib`` (run in a worker thread so the event loop is never blocked).

Incoming ``msg`` frames are handed to ``on_message`` and are deliberately *not*
acked here: delivery is at-least-once, and the model-facing layer decides when a
message has actually been consumed.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import defaultdict, deque
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping

import websockets
from websockets.exceptions import ConnectionClosed

from .protocol import (
    PROTOCOL_VERSION,
    PROTOCOL_VERSION_V2,
    CrossMessageError,
    Identity,
    build_ack,
    build_hello,
    build_lookup,
    build_ping,
    build_rename,
    build_room,
    build_send,
    build_status,
    decode_frame,
    encode_frame,
    error_from_frame,
    parse_target,
    session_id_from_env,
    validate_address,
    validate_component,
    validate_message_id,
    validate_room_name,
)

logger = logging.getLogger(__name__)

MessageHandler = Callable[[Mapping[str, Any]], Any | Awaitable[Any]]

DEFAULT_SEND_CONFIRM_SECONDS = 1.0
DEFAULT_SEND_RESULT_SECONDS = 5.0

# Handshake failures that retrying cannot fix. They stop the reconnect
# supervisor for the life of the process (protocol v2 §14.3).
FATAL_HANDSHAKE_CODES = frozenset(
    {
        "unauthorized",
        "protocol_mismatch",
        "unsupported_codec",
        "invalid_frame",
        "too_large",
        "kicked",
        "token_revoked",
        "address_in_use",
        "session_mismatch",
    }
)


def _session_name_from_env(env: Mapping[str, str] | None = None) -> str | None:
    """Read a user-set Claude Code session name from ``sessions/<pid>.json``.

    ``/rename`` writes ``name`` with ``nameSource: "user"``. Auto-derived or
    collision names are ignored so they do not churn the bus identity.
    """

    env = os.environ if env is None else env
    pid = env.get("CLAUDE_PID")
    data: dict[str, Any] | None = None
    if pid:
        path = Path.home() / ".claude" / "sessions" / f"{pid}.json"
        try:
            parsed = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                data = parsed
        except (OSError, json.JSONDecodeError):
            return None
    else:
        from .telemetry import read_live_claude_session

        data = read_live_claude_session(env)
    if not data or data.get("nameSource") != "user":
        return None
    name = data.get("name")
    if not isinstance(name, str):
        return None
    try:
        return validate_component(name, "name")
    except CrossMessageError:
        return None


def _state_path_for(seed: str) -> Path:
    """Per-agent state file keyed by a hash of the token and address.

    The raw token never reaches the path or the file.  ``agent_id``, the local
    session id, and a Hub-issued ``session_secret`` are persisted here.
    """

    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:16]
    return Path.home() / ".crossmessage" / "state" / f"{digest}.json"


def _is_uuid(value: str) -> bool:
    try:
        uuid.UUID(value)
    except (ValueError, AttributeError):
        return False
    return True


def _confirm_timeout_from_env() -> float:
    """Read ``CM_SEND_CONFIRM_MS`` (milliseconds; 0 disables confirmation).

    This is the v1 fallback only: protocol 2 waits for a positive
    ``send_result`` instead.
    """

    raw = os.environ.get("CM_SEND_CONFIRM_MS")
    if raw is None or not raw.strip():
        return DEFAULT_SEND_CONFIRM_SECONDS
    try:
        millis = float(raw)
    except ValueError:
        logger.warning("invalid CM_SEND_CONFIRM_MS=%r; using the default", raw)
        return DEFAULT_SEND_CONFIRM_SECONDS
    return max(millis, 0.0) / 1000.0


def _send_result_timeout_from_env() -> float:
    """Read ``CM_SEND_RESULT_TIMEOUT_MS`` (milliseconds; v2 protocol)."""

    raw = os.environ.get("CM_SEND_RESULT_TIMEOUT_MS")
    if raw is None or not raw.strip():
        return DEFAULT_SEND_RESULT_SECONDS
    try:
        millis = float(raw)
    except ValueError:
        logger.warning("invalid CM_SEND_RESULT_TIMEOUT_MS=%r; using the default", raw)
        return DEFAULT_SEND_RESULT_SECONDS
    return max(millis, 0.0) / 1000.0


def _error_applies_to(error: CrossMessageError, target: Mapping[str, Any]) -> bool:
    """Whether a hub error names the target of a send.

    Error frames carry no correlation id, so a confirmation window can only
    attribute an error by the target it names (``unknown agent: <id|address>``,
    ``not joined to room: <name>``).  Errors that name something else are left
    for their own caller instead of failing an unrelated send.
    """

    message = error.message or ""
    kind = target.get("kind")
    if kind == "agent":
        ident = target.get("id") or target.get("name")
        return bool(ident) and str(ident) in message
    if kind == "room":
        name = target.get("name")
        return bool(name) and str(name) in message
    return False

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


def normalize_hub_url(hub: str) -> tuple[str, str]:
    """Return ``(websocket_url, http_base)`` for a ``CM_HUB`` value.

    Accepts ``ws://``, ``wss://``, ``http://``, ``https://``, or a bare
    ``host:port``.  A trailing ``/ws`` is tolerated.  The hub serves HTTP and
    WebSocket on the same port, so the HTTP base is derived from the same
    authority.
    """

    if not isinstance(hub, str) or not hub.strip():
        raise CrossMessageError("config", "CM_HUB is empty")
    value = hub.strip().rstrip("/")
    if value.endswith("/ws"):
        value = value[: -len("/ws")].rstrip("/")
    lower = value.lower()
    if lower.startswith("ws://"):
        return value + "/ws", "http://" + value[len("ws://") :]
    if lower.startswith("wss://"):
        return value + "/ws", "https://" + value[len("wss://") :]
    if lower.startswith("http://"):
        return "ws://" + value[len("http://") :] + "/ws", value
    if lower.startswith("https://"):
        return "wss://" + value[len("https://") :] + "/ws", value
    if "://" in value:
        raise CrossMessageError("config", f"unsupported CM_HUB scheme: {value}")
    return "ws://" + value + "/ws", "http://" + value


def _safe_header_filename(name: str) -> str:
    """Make a filename safe for the ``x-filename`` HTTP header (latin-1)."""

    cleaned = []
    for ch in name:
        try:
            ch.encode("latin-1")
        except UnicodeEncodeError:
            cleaned.append("_")
        else:
            cleaned.append("_" if ch in "\r\n\t" or ord(ch) < 32 else ch)
    return "".join(cleaned) or "upload.bin"


def _describe_exception(exc: BaseException) -> str:
    if isinstance(exc, CrossMessageError):
        return str(exc)
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
        return "connection timed out"
    if isinstance(exc, ConnectionClosed):
        return "connection closed"
    text = str(exc).strip()
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__


def check_welcome(
    welcome: Mapping[str, Any],
    *,
    expected_protocol: int = PROTOCOL_VERSION_V2,
    allow_msgpack: bool = True,
) -> str:
    """Validate the protocol/codec fields of a welcome frame.

    Returns the negotiated codec.  Raises ``protocol_mismatch`` for a hub that
    speaks a different protocol version instead of silently accepting it.
    """

    protocol = welcome.get("protocol")
    if protocol != expected_protocol:
        raise CrossMessageError(
            "protocol_mismatch",
            f"hub welcome protocol {protocol!r} is not {expected_protocol}",
        )
    codec = welcome.get("codec")
    allowed = (None, "json", "msgpack") if allow_msgpack else (None, "json")
    if codec not in allowed:
        raise CrossMessageError(
            "unsupported_codec", f"hub negotiated unsupported codec {codec!r}"
        )
    if not isinstance(welcome.get("agent_id"), str):
        raise CrossMessageError("invalid_frame", "welcome is missing agent_id")
    return str(codec or "json")


class HubClient:
    """A single-agent hub client.

    Call :meth:`start` to launch the reconnect supervisor and
    :meth:`wait_connected` when a tool needs a live connection.  ``start`` does
    not block on the hub being reachable; the supervisor keeps retrying with
    exponential backoff (1 s .. 30 s).
    """

    def __init__(
        self,
        hub: str,
        token: str,
        identity: Identity,
        *,
        on_message: MessageHandler | None = None,
        ping_interval: float = 15.0,
        pong_timeout: float = 45.0,
        connect_timeout: float = 10.0,
        http_timeout: float = 120.0,
        backoff_initial: float = 1.0,
        backoff_max: float = 30.0,
        max_frame_bytes: int = 8 * 1024 * 1024,
        ip: str | None = None,
        port: int = 0,
        send_confirm_timeout: float | None = None,
        send_result_timeout: float | None = None,
        protocol: int = PROTOCOL_VERSION_V2,
        requested_role: str | None = None,
        session: str | None = None,
        session_secret: str | None = None,
        codecs: list[str] | None = None,
        rooms: list[str] | None = None,
        state_path: Path | None = None,
    ) -> None:
        if protocol not in (PROTOCOL_VERSION, PROTOCOL_VERSION_V2):
            raise CrossMessageError(
                "protocol_mismatch", f"unsupported protocol version {protocol!r}"
            )
        if requested_role is not None and requested_role not in {"member", "leader"}:
            raise CrossMessageError(
                "config", "requested_role must be member or leader"
            )
        self.hub = hub
        self._token = token
        self.identity = identity
        self.protocol = protocol
        self.requested_role = requested_role
        self.ws_url, self.http_base = normalize_hub_url(hub)
        self._on_message = on_message
        self._codecs = codecs or (
            ["msgpack", "json"] if protocol == PROTOCOL_VERSION_V2 else ["json"]
        )
        self._rooms = list(rooms or [])
        self._codec = "json"
        self._role: str | None = None
        self._features: list[str] = []
        self._session_id = session or None
        self._session_secret = session_secret or ""
        self._replace_session = False
        self._session_epoch = 0
        self._previous_session: str | None = None
        self._previous_session_secret: str | None = None
        self._reconnect_now = False
        self._explicit_state_path = state_path is not None
        self._state_path = state_path
        if (
            self._state_path is None
            and token
            and protocol == PROTOCOL_VERSION_V2
        ):
            # Key the per-session state by a value that survives a token
            # rotation: the session id, the proxy-issued secret, or (last
            # resort) the token plus address.
            state_seed = (
                f"{session or os.environ.get('CM_SESSION_SECRET') or session_id_from_env() or token}"
                f"\0{identity.address}"
            )
            self._state_path = _state_path_for(state_seed)
        self._send_results: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._rename_waiters: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._lookup_waiters: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._name_sync_task: asyncio.Task[None] | None = None
        self.ping_interval = ping_interval
        self.pong_timeout = pong_timeout
        self.connect_timeout = connect_timeout
        self.http_timeout = http_timeout
        self._backoff_initial = backoff_initial
        self._backoff_max = backoff_max
        self._backoff = backoff_initial
        self._max_frame_bytes = max_frame_bytes
        self._ip = ip
        self._port = port

        self._ws: Any | None = None
        self._supervisor_task: asyncio.Task[None] | None = None
        self._connected = asyncio.Event()
        self._closing = False
        self._agent_id: str | None = None
        self._pending_count = 0
        self._presence: dict[str, dict[str, Any]] = {}
        self._room_waiters: dict[str, deque[asyncio.Future[dict[str, Any]]]] = defaultdict(deque)
        self._last_room: dict[str, Any] | None = None
        self._last_ack: dict[str, Any] | None = None
        self._last_pong_ts: int | None = None
        self._last_pong_monotonic = time.monotonic()
        self._last_error: str | None = None
        self._last_error_frame: dict[str, Any] | None = None
        self._fatal_code: str | None = None
        self._status = "idle"
        self._generation = 0
        self._send_lock = asyncio.Lock()
        self._send_confirm_timeout = (
            _confirm_timeout_from_env()
            if send_confirm_timeout is None
            else max(send_confirm_timeout, 0.0)
        )
        self._send_result_timeout = (
            _send_result_timeout_from_env()
            if send_result_timeout is None
            else max(send_result_timeout, 0.0)
        )
        self._send_confirm_lock = asyncio.Lock()
        self._error_seq = 0
        self._error_event = asyncio.Event()
        self._apply_persisted_identity()

    # -- persisted identity / native rename -----------------------------

    def _apply_persisted_identity(self) -> None:
        if self._state_path is None:
            return
        try:
            data = json.loads(self._state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            data = {}
        if not isinstance(data, dict):
            data = {}

        persisted_session = data.get("session_id")
        if not isinstance(persisted_session, str) or not persisted_session:
            persisted_session = None
        if not self._session_id:
            # Headless: reuse the persisted local session id, or mint one.
            self._session_id = persisted_session or uuid.uuid4().hex
        same_session = persisted_session == self._session_id
        if not same_session:
            # A different host session must not inherit another session's id
            # claim or binding proof; the Hub would reject it.
            return
        agent_id = data.get("agent_id")
        if isinstance(agent_id, str) and _is_uuid(agent_id):
            self._agent_id = agent_id
        name = data.get("name")
        if isinstance(name, str) and name:
            try:
                validate_component(name, "name")
            except CrossMessageError:
                name = None
            if name:
                self.identity = Identity(
                    machine=self.identity.machine,
                    harness=self.identity.harness,
                    name=name,
                    cwd=self.identity.cwd,
                )
        if not self._session_secret:
            secret = data.get("session_secret")
            if isinstance(secret, str):
                self._session_secret = secret
        previous = data.get("previous_session")
        if isinstance(previous, str) and previous and not self._replace_session:
            previous_secret = data.get("previous_session_secret")
            self._replace_session = True
            self._previous_session = previous
            self._previous_session_secret = (
                previous_secret if isinstance(previous_secret, str) and previous_secret else None
            )

    def _apply_native_name(self) -> None:
        native = _session_name_from_env()
        if not native or native == self.identity.name:
            return
        self.identity = Identity(
            machine=self.identity.machine,
            harness=self.identity.harness,
            name=native,
            cwd=self.identity.cwd,
        )

    def _save_state(self) -> None:
        if self._state_path is None:
            return
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path.with_name(f".{self._state_path.name}.{os.getpid()}.tmp")
            tmp.write_text(
                json.dumps(
                    {
                        "agent_id": self._agent_id,
                        "name": self.identity.name,
                        "session_id": self._session_id,
                        "session_secret": self._session_secret or None,
                        # Pending /clear rotation proof: persisted so a restart
                        # before the Hub accepts the replacement can still prove
                        # ownership of the previous binding.
                        "previous_session": (
                            self._previous_session if self._replace_session else None
                        ),
                        "previous_session_secret": (
                            self._previous_session_secret if self._replace_session else None
                        ),
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            if os.name != "nt":
                os.chmod(tmp, 0o600)
            os.replace(tmp, self._state_path)
        except OSError as exc:
            logger.warning("failed to persist crossmessage identity: %s", exc)

    async def _name_sync_loop(self) -> None:
        """Mirror a native Claude Code ``/rename`` to the hub."""

        while not self._closing:
            await asyncio.sleep(5.0)
            native = _session_name_from_env()
            if not native or native == self.identity.name:
                continue
            try:
                await self.rename(native)
            except Exception as exc:  # noqa: BLE001 - retry on the next tick
                logger.debug("native rename sync failed: %s", exc)

    # -- lifecycle -----------------------------------------------------

    @property
    def connected(self) -> bool:
        return self._connected.is_set() and self._ws is not None

    @property
    def agent_id(self) -> str | None:
        return self._agent_id

    @property
    def role(self) -> str | None:
        """Effective role from the last ``welcome`` (``member``/``leader``)."""

        return self._role

    @property
    def features(self) -> list[str]:
        return list(self._features)

    @property
    def session_id(self) -> str | None:
        return self._session_id

    @property
    def session_secret(self) -> str:
        return self._session_secret

    @property
    def pending_count(self) -> int:
        return self._pending_count

    @property
    def last_error(self) -> str | None:
        return self._last_error

    @property
    def last_pong_ts(self) -> int | None:
        return self._last_pong_ts

    @property
    def status(self) -> str:
        return self._status

    @property
    def connection_generation(self) -> int:
        """Increments on every successful welcome (used to resend presence)."""

        return self._generation

    def set_message_handler(self, handler: MessageHandler | None) -> None:
        self._on_message = handler

    async def start(self) -> None:
        """Start the reconnect supervisor (non-blocking)."""

        if self._supervisor_task is not None and not self._supervisor_task.done():
            return
        self._closing = False
        self._supervisor_task = asyncio.create_task(
            self._supervise(), name=f"crossmessage-{self.identity.name}"
        )
        if self.protocol == PROTOCOL_VERSION_V2 and self._name_sync_task is None:
            self._name_sync_task = asyncio.create_task(
                self._name_sync_loop(), name="crossmessage-name-sync"
            )

    async def wait_connected(self, timeout: float = 10.0) -> None:
        try:
            await asyncio.wait_for(self._connected.wait(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            detail = self._last_error or "connection timed out"
            raise CrossMessageError(
                "unavailable", f"hub {self.hub} is unavailable: {detail}"
            ) from exc

    async def rotate_session(self, new_session_id: str) -> None:
        """Disconnect the current agent and register a fresh agent id for a new host session.

        Used when Claude Code executes ``/clear`` inside an existing MCP process:
        the new agent inherits ``self.identity`` (keeping the existing name until
        explicitly renamed) and asks the Hub to retire the previous canonical
        binding into an offline history entry.
        """

        cleaned = (new_session_id or "").strip()
        if not cleaned or cleaned == self._session_id:
            return

        if not self._replace_session:
            self._previous_session = self._session_id
            self._previous_session_secret = self._session_secret or None
        self._replace_session = True
        self._agent_id = None
        self._session_id = cleaned
        self._session_secret = ""
        self._fatal_code = None
        self._status = "idle"
        self._backoff = self._backoff_initial
        self._reconnect_now = True

        if (
            not self._explicit_state_path
            and self._token
            and self.protocol == PROTOCOL_VERSION_V2
        ):
            state_seed = f"{cleaned}\0{self.identity.address}"
            self._state_path = _state_path_for(state_seed)
        self._session_epoch += 1
        self._save_state()

        self._connected.clear()
        ws = self._ws
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
        if not self._closing and (
            self._supervisor_task is None or self._supervisor_task.done()
        ):
            self._supervisor_task = asyncio.create_task(
                self._supervise(), name=f"crossmessage-{self.identity.name}"
            )

    async def close(self) -> None:
        self._closing = True
        task = self._supervisor_task
        self._supervisor_task = None
        if task is not None:
            task.cancel()
        name_task = self._name_sync_task
        self._name_sync_task = None
        if name_task is not None:
            name_task.cancel()
        ws = self._ws
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
        if task is not None:
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        if name_task is not None:
            try:
                await name_task
            except (asyncio.CancelledError, Exception):
                pass
        self._connected.clear()
        self._ws = None
        self._fail_room_waiters(CrossMessageError("unavailable", "client closed"))
        self._fail_result_waiters(CrossMessageError("unavailable", "client closed"))

    # -- connection state machine --------------------------------------

    async def _supervise(self) -> None:
        while not self._closing:
            try:
                await self._connect_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - reconnects on failure
                self._last_error = _describe_exception(exc)
                logger.debug("hub connection failed: %s", self._last_error)
                if isinstance(exc, CrossMessageError) and exc.code in FATAL_HANDSHAKE_CODES:
                    self._fatal_code = exc.code
                    logger.error(
                        "hub handshake rejected permanently (%s); stopping reconnect",
                        exc.code,
                    )
                    return
            if self._closing:
                break
            if self._reconnect_now:
                self._reconnect_now = False
                continue
            delay = min(self._backoff, self._backoff_max)
            self._backoff = min(self._backoff_max, max(self._backoff_initial, self._backoff * 2))
            try:
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                raise

    async def _connect_once(self) -> None:
        ws = await websockets.connect(
            self.ws_url,
            open_timeout=self.connect_timeout,
            close_timeout=2,
            max_size=self._max_frame_bytes,
            ping_interval=None,
            ping_timeout=None,
        )
        ping_task: asyncio.Task[None] | None = None
        epoch = self._session_epoch
        try:
            self._apply_native_name()
            hello = build_hello(
                self._token,
                self.identity,
                codecs=self._codecs,
                ip=self._ip,
                port=self._port,
                protocol=self.protocol,
                agent_id=self._agent_id,
                rooms=self._rooms,
                session=self._session_id,
                session_secret=self._session_secret or None,
                requested_role=self.requested_role,
                replace_session=self._replace_session,
                previous_session=self._previous_session,
                previous_session_secret=self._previous_session_secret,
            )
            await ws.send(json.dumps(hello, ensure_ascii=False, separators=(",", ":")))
            welcome = await self._await_welcome(ws)
            if epoch != self._session_epoch:
                # rotate_session() ran while this handshake was in flight: the
                # welcome belongs to the retired session. Drop it without
                # touching the pending replacement state and reconnect at once.
                # If it minted the retired session's first secret, keep it as
                # the replacement proof.
                stale_secret = welcome.get("session_secret")
                if (
                    self._replace_session
                    and not self._previous_session_secret
                    and isinstance(stale_secret, str)
                    and stale_secret
                ):
                    self._previous_session_secret = stale_secret
                    self._save_state()
                self._reconnect_now = True
                return

            agent_id = self._apply_welcome(welcome)
            self._agent_id = agent_id
            self._replace_session = False
            self._previous_session = None
            self._previous_session_secret = None
            self._save_state()
            self._last_error = None
            self._last_error_frame = None
            self._backoff = self._backoff_initial
            self._generation += 1
            self._last_pong_monotonic = time.monotonic()
            self._ws = ws
            self._connected.set()
            logger.debug(
                "connected to hub as %s (protocol %d, role %s)",
                self.identity.address,
                self.protocol,
                self._role,
            )
            ping_task = asyncio.create_task(self._ping_loop(ws), name="crossmessage-ping")
            await self._reader_loop(ws)
        finally:
            self._connected.clear()
            self._ws = None
            if ping_task is not None:
                ping_task.cancel()
                try:
                    await ping_task
                except (asyncio.CancelledError, Exception):
                    pass
            try:
                await ws.close()
            except Exception:
                pass
            self._fail_room_waiters(
                CrossMessageError("unavailable", "connection to the hub was lost")
            )
            self._fail_result_waiters(
                CrossMessageError("unavailable", "connection to the hub was lost")
            )

    def _apply_welcome(self, welcome: Mapping[str, Any]) -> str:
        """Validate a welcome frame and adopt its role, features, and binding.

        Returns the Hub-assigned agent id.  Protocol 2 connections use whatever
        role the Hub computed; when a welcome omits ``role`` (an older hub) the
        adapter assumes the *lower* role rather than granting leadership.  A
        locally requested ``member`` always caps the role.
        """

        self._codec = check_welcome(
            welcome,
            expected_protocol=self.protocol,
            allow_msgpack=self.protocol == PROTOCOL_VERSION_V2,
        )
        role = welcome.get("role")
        if role not in {"member", "leader"}:
            role = "leader" if self.protocol == PROTOCOL_VERSION else "member"
        if self.requested_role == "member":
            role = "member"
        self._role = role
        features = welcome.get("features")
        self._features = (
            [str(feature) for feature in features if isinstance(feature, str)]
            if isinstance(features, list)
            else []
        )
        secret = welcome.get("session_secret")
        if isinstance(secret, str) and secret:
            self._session_secret = secret
        self._pending_count = int(welcome.get("pending") or 0)
        self._replace_presence(welcome.get("agents"))
        return str(welcome["agent_id"])

    async def _await_welcome(self, ws: Any) -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.connect_timeout
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise CrossMessageError("unavailable", "timed out waiting for welcome")
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except asyncio.TimeoutError as exc:
                raise CrossMessageError("unavailable", "timed out waiting for welcome") from exc
            except ConnectionClosed as exc:
                raise CrossMessageError(
                    "unavailable", "connection closed during handshake"
                ) from exc
            frame = decode_frame(raw)
            tag = frame.get("t")
            if tag == "welcome":
                return frame
            if tag == "error":
                raise error_from_frame(frame)
            # Presence, msg, or pong frames may race the handshake; dispatch
            # them by tag instead of counting frames.
            await self._dispatch(frame)

    async def _reader_loop(self, ws: Any) -> None:
        while not self._closing:
            try:
                raw = await ws.recv()
            except ConnectionClosed:
                return
            try:
                frame = decode_frame(raw, self._codec)
            except CrossMessageError as exc:
                logger.debug("ignoring undecodable hub frame: %s", exc)
                continue
            try:
                await self._dispatch(frame)
            except Exception:  # noqa: BLE001 - one bad frame must not kill the reader
                logger.exception("failed to dispatch hub frame %r", frame.get("t"))

    async def _ping_loop(self, ws: Any) -> None:
        """Send application pings and close the socket when pongs stop.

        The hub answers every ``ping`` with ``pong``.  If no pong arrives for
        ``pong_timeout`` seconds (default 45 s, three ping periods), the socket
        may be half-open (SIGSTOP, dropped route); close it so the supervisor
        reconnects instead of reporting a permanently "connected" client.
        """

        loop = asyncio.get_running_loop()
        tick = max(0.01, min(self.ping_interval, 1.0))
        next_ping = loop.time() + self.ping_interval
        try:
            while not self._closing:
                await asyncio.sleep(tick)
                now = loop.time()
                if now - self._last_pong_monotonic > self.pong_timeout:
                    logger.debug(
                        "pong watchdog expired after %.1fs; closing connection",
                        now - self._last_pong_monotonic,
                    )
                    try:
                        await ws.close()
                    except Exception:
                        pass
                    return
                if now >= next_ping:
                    # Protocol §11: every post-welcome client frame, including
                    # ping, must use the negotiated codec.  A text frame on a
                    # msgpack connection is ``invalid_frame`` and breaks the
                    # keepalive (and therefore forces a 45 s reconnect).
                    payload = encode_frame(build_ping(), self._codec)
                    async with self._send_lock:
                        await ws.send(payload)
                    next_ping = now + self.ping_interval
        except asyncio.CancelledError:
            raise
        except Exception:
            # The reader/supervisor notices the broken socket and reconnects.
            try:
                await ws.close()
            except Exception:
                pass

    async def _dispatch(self, frame: Mapping[str, Any]) -> None:
        tag = frame.get("t")
        if tag == "msg":
            msg = frame.get("msg")
            if isinstance(msg, Mapping):
                await self._deliver(msg)
            return
        if tag == "presence":
            self._replace_presence(frame.get("agents"))
            return
        if tag == "room":
            name = frame.get("name")
            self._last_room = dict(frame)
            waiters = self._room_waiters.get(name) if isinstance(name, str) else None
            if waiters:
                future = waiters.popleft()
                if not waiters:
                    self._room_waiters.pop(name, None)
                if not future.done():
                    future.set_result(dict(frame))
            return
        if tag == "ack":
            self._last_ack = dict(frame)
            return
        if tag == "send_result":
            request_id = frame.get("request_id")
            if isinstance(request_id, str):
                future = self._send_results.pop(request_id, None)
                if future is not None and not future.done():
                    future.set_result(dict(frame))
            return
        if tag == "rename_result":
            request_id = frame.get("request_id")
            if isinstance(request_id, str):
                future = self._rename_waiters.pop(request_id, None)
                if future is not None and not future.done():
                    future.set_result(dict(frame))
            return
        if tag == "lookup_result":
            request_id = frame.get("request_id")
            if isinstance(request_id, str):
                future = self._lookup_waiters.pop(request_id, None)
                if future is not None and not future.done():
                    future.set_result(dict(frame))
            return
        if tag == "pong":
            ts = frame.get("ts")
            self._last_pong_ts = ts if isinstance(ts, int) else None
            self._last_pong_monotonic = time.monotonic()
            return
        if tag == "welcome":
            # A duplicate welcome should not normally occur; treat it as a
            # refreshed snapshot rather than corrupting state.
            self._agent_id = frame.get("agent_id", self._agent_id)
            role = frame.get("role")
            if role in {"member", "leader"}:
                self._role = "member" if self.requested_role == "member" else role
            secret = frame.get("session_secret")
            if isinstance(secret, str) and secret:
                self._session_secret = secret
            self._replace_presence(frame.get("agents"))
            return
        if tag == "error":
            error = error_from_frame(frame)
            self._last_error = str(error)
            self._last_error_frame = dict(frame)
            self._error_seq += 1
            self._error_event.set()
            logger.debug("hub error frame: %s", error)
            return
        logger.debug("ignoring unknown hub frame tag %r", tag)

    async def _deliver(self, msg: Mapping[str, Any]) -> None:
        handler = self._on_message
        if handler is None:
            return
        try:
            result = handler(msg)
            if inspect.isawaitable(result):
                await result
        except Exception:  # noqa: BLE001 - a consumer bug must not drop the socket
            logger.exception("on_message handler failed")

    def _replace_presence(self, agents: Any) -> None:
        if not isinstance(agents, list):
            return
        cache: dict[str, dict[str, Any]] = {}
        for agent in agents:
            if not isinstance(agent, Mapping):
                continue
            address = agent.get("address")
            if isinstance(address, str) and address:
                cache[address] = dict(agent)
        self._presence = cache

    def _fail_room_waiters(self, error: CrossMessageError) -> None:
        waiters = self._room_waiters
        self._room_waiters = defaultdict(deque)
        for queue in waiters.values():
            for future in queue:
                if not future.done():
                    future.set_exception(error)

    def _fail_result_waiters(self, error: CrossMessageError) -> None:
        for mapping in (
            self._send_results,
            self._rename_waiters,
            self._lookup_waiters,
        ):
            waiters = list(mapping.values())
            mapping.clear()
            for future in waiters:
                if not future.done():
                    future.set_exception(error)

    # -- sending -------------------------------------------------------

    def _require_connection(self) -> Any:
        if not self.connected:
            detail = self._last_error or "not connected"
            raise CrossMessageError(
                "unavailable", f"hub {self.hub} is unavailable: {detail}"
            )
        return self._ws

    async def _send_frame(self, frame: Mapping[str, Any]) -> None:
        ws = self._require_connection()
        payload = encode_frame(frame, self._codec)
        async with self._send_lock:
            try:
                await ws.send(payload)
            except Exception as exc:  # noqa: BLE001 - map transport errors
                self._last_error = _describe_exception(exc)
                raise CrossMessageError(
                    "unavailable", f"failed to send to hub: {self._last_error}"
                ) from exc

    async def send(
        self,
        to: str | Mapping[str, Any],
        message: str | None = None,
        *,
        kind: str = "text",
        body: Mapping[str, Any] | None = None,
        thread_id: str | None = None,
        reply_to: str | None = None,
        expires_at: int | None = None,
        ack_required: bool = True,
        confirm: bool | None = None,
    ) -> dict[str, Any] | None:
        """Send one envelope.

        Protocol 2 waits for a positive ``send_result`` and returns it (raising
        on ``rejected``); a timeout is an ``unknown`` error, never ``sent``.
        The legacy v1 path waits briefly for a target-specific error
        (``CM_SEND_CONFIRM_MS``) and returns ``None``.
        """

        if (
            self.protocol == PROTOCOL_VERSION_V2
            and isinstance(to, str)
            and to.startswith("name:")
        ):
            matches = (await self.lookup(to[len("name:") :])).get("matches") or []
            if not matches:
                raise CrossMessageError(
                    "unknown_agent", f"no registered agent named {to[len('name:'):]!r}"
                )
            if len(matches) > 1:
                candidates = ", ".join(
                    f"{match.get('id')} ({match.get('address')})" for match in matches
                )
                raise CrossMessageError(
                    "ambiguous_name",
                    f"name matches {len(matches)} agents: {candidates}",
                )
            target = parse_target(f"id:{matches[0]['id']}")
        else:
            target = parse_target(to)
        if self.protocol == PROTOCOL_VERSION_V2:
            request_id = uuid.uuid4().hex
            frame = build_send(
                target=target,
                kind=kind,
                body=body,
                text=message,
                thread_id=thread_id or None,
                reply_to=reply_to or None,
                expires_at=expires_at,
                ack_required=ack_required,
                request_id=request_id,
            )
            loop = asyncio.get_running_loop()
            future: asyncio.Future[dict[str, Any]] = loop.create_future()
            self._send_results[request_id] = future
            try:
                await self._send_frame(frame)
                result = await asyncio.wait_for(
                    future, timeout=self._send_result_timeout
                )
            except asyncio.TimeoutError as exc:
                self._send_results.pop(request_id, None)
                raise CrossMessageError(
                    "unknown", "timed out waiting for send_result from the hub"
                ) from exc
            except Exception:
                self._send_results.pop(request_id, None)
                raise
            if result.get("status") == "rejected":
                code = result.get("code")
                message_text = result.get("message")
                raise CrossMessageError(
                    code if isinstance(code, str) else "rejected",
                    message_text if isinstance(message_text, str) else "send rejected",
                )
            return result

        frame = build_send(
            target=target,
            kind=kind,
            body=body,
            text=message,
            thread_id=thread_id or None,
            reply_to=reply_to or None,
            expires_at=expires_at,
            ack_required=ack_required,
        )
        if confirm is None:
            confirm = self._send_confirm_timeout > 0
        async with self._send_confirm_lock:
            before = self._error_seq
            await self._send_frame(frame)
            if not confirm:
                return None
            await self._await_send_error(target, before, self._send_confirm_timeout)
        return None

    async def rename(self, name: str) -> dict[str, Any]:
        """Rename this agent; the hub closes the socket and the supervisor
        reconnects with the stable id and the new name."""

        if self.protocol != PROTOCOL_VERSION_V2:
            raise CrossMessageError(
                "not_supported", "rename requires protocol 2"
            )
        request_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._rename_waiters[request_id] = future
        try:
            await self._send_frame(build_rename(name, request_id=request_id))
            result = await asyncio.wait_for(future, timeout=self._send_result_timeout)
        except asyncio.TimeoutError as exc:
            self._rename_waiters.pop(request_id, None)
            raise CrossMessageError("unknown", "timed out waiting for rename_result") from exc
        except Exception:
            self._rename_waiters.pop(request_id, None)
            raise
        if result.get("status") != "renamed":
            code = result.get("code")
            message_text = result.get("message")
            raise CrossMessageError(
                code if isinstance(code, str) else "rejected",
                message_text if isinstance(message_text, str) else "rename rejected",
            )
        address = result.get("address")
        if isinstance(address, str):
            parts = address.split("/")
            if len(parts) == 3:
                self.identity = Identity(
                    machine=parts[0],
                    harness=parts[1],
                    name=parts[2],
                    cwd=self.identity.cwd,
                )
        self._save_state()
        return result

    async def lookup(
        self,
        name: str,
        *,
        machine: str | None = None,
        harness: str | None = None,
        limit: int | None = None,
        since: int | None = None,
        until: int | None = None,
    ) -> dict[str, Any]:
        if self.protocol != PROTOCOL_VERSION_V2:
            raise CrossMessageError(
                "not_supported", "lookup requires protocol 2"
            )
        request_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._lookup_waiters[request_id] = future
        try:
            await self._send_frame(
                build_lookup(
                    name,
                    machine=machine,
                    harness=harness,
                    limit=limit,
                    since=since,
                    until=until,
                    request_id=request_id,
                )
            )
            return await asyncio.wait_for(future, timeout=self._send_result_timeout)
        except asyncio.TimeoutError as exc:
            self._lookup_waiters.pop(request_id, None)
            raise CrossMessageError("unknown", "timed out waiting for lookup_result") from exc
        except Exception:
            self._lookup_waiters.pop(request_id, None)
            raise

    # -- leader-only session control (HTTP plane) ----------------------

    def _require_leader(self, action: str) -> None:
        if self.protocol != PROTOCOL_VERSION_V2:
            raise CrossMessageError(
                "not_leader", f"{action} requires protocol 2 and a leader role"
            )
        if self._role != "leader":
            raise CrossMessageError(
                "not_leader", f"role {self._role or 'unknown'} cannot {action}"
            )

    async def resolve_agent_id(self, address_or_id: str) -> str:
        """Resolve ``id:<uuid>``, a bare UUID, a full address, or a short name."""

        value = (address_or_id or "").strip()
        if value.startswith("name:"):
            value = value[len("name:") :].strip()
        if not value:
            raise CrossMessageError("invalid_target", "wake target is empty")
        if value.startswith("id:"):
            return validate_message_id(value[len("id:") :])
        if _is_uuid(value):
            return str(uuid.UUID(value))
        if "/" in value:
            machine, harness, name = validate_address(value)
            result = await self.lookup(
                name, machine=machine, harness=harness, limit=100
            )
        else:
            result = await self.lookup(value, limit=100)
        matches = result.get("matches")
        matches = matches if isinstance(matches, list) else []
        if not matches:
            raise CrossMessageError(
                "unknown_agent", f"no registered agent matches {value!r}"
            )
        if len(matches) > 1:
            candidates = ", ".join(
                f"{match.get('id')} ({match.get('address')})"
                for match in matches
                if isinstance(match, Mapping)
            )
            raise CrossMessageError(
                "ambiguous_host",
                f"wake target {value!r} matches {len(matches)} agents: {candidates}",
            )
        return validate_message_id(matches[0].get("id"))

    async def create(
        self,
        *,
        machine: str,
        harness: str,
        cwd: str,
        prompt: str,
        rooms: list[str] | None = None,
        name: str | None = None,
        model: str | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Create a session through the machine's ``cm-proxy`` (leader only)."""

        self._require_leader("create a session")
        validate_component(machine, "machine")
        validate_component(harness, "harness")
        if not isinstance(cwd, str) or not cwd.strip():
            raise CrossMessageError("invalid_argument", "cwd must be a non-empty path")
        if not isinstance(prompt, str) or not prompt.strip():
            raise CrossMessageError("invalid_argument", "prompt must be non-empty")
        room_list = [validate_room_name(room) for room in (rooms or [])]
        payload: dict[str, Any] = {
            "machine": machine,
            "harness": harness,
            "cwd": cwd,
            "prompt": prompt,
            "params": dict(params or {}),
        }
        if room_list:
            payload["rooms"] = room_list
        if name:
            validate_component(name, "name")
            payload["name"] = name
        if model and model.strip():
            payload["model"] = model.strip()
        return await asyncio.to_thread(self._post_json_sync, "/api/create", payload)

    async def wake(self, address_or_id: str, *, prompt: str | None = None) -> dict[str, Any]:
        """Wake an offline wakeable agent through its proxy (leader only)."""

        self._require_leader("wake an agent")
        agent_id = await self.resolve_agent_id(address_or_id)
        body: dict[str, Any] = {}
        if prompt and prompt.strip():
            body["prompt"] = prompt.strip()
        return await asyncio.to_thread(
            self._post_json_sync, f"/api/agents/{agent_id}/wake", body
        )

    def _post_json_sync(
        self, path: str, payload: Mapping[str, Any]
    ) -> dict[str, Any]:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
        headers = self._auth_headers(
            {"Content-Type": "application/json", "Accept": "application/json"}
        )
        request = urllib.request.Request(
            f"{self.http_base}{path}", data=body, method="POST", headers=headers
        )
        try:
            with urllib.request.urlopen(request, timeout=self.http_timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            raise _http_error(exc) from exc
        except urllib.error.URLError as exc:
            raise CrossMessageError(
                "unavailable", f"hub HTTP unavailable: {exc.reason}"
            ) from exc
        except OSError as exc:
            raise CrossMessageError("unavailable", f"hub request failed: {exc}") from exc
        if not raw.strip():
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CrossMessageError("internal", "hub returned invalid JSON") from exc
        return data if isinstance(data, dict) else {"result": data}

    async def _await_send_error(
        self, target: Mapping[str, Any], before: int, timeout: float
    ) -> None:
        if timeout <= 0:
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            self._error_event.clear()
            if self._error_seq > before and self._last_error_frame is not None:
                error = error_from_frame(self._last_error_frame)
                if _error_applies_to(error, target):
                    raise error
                before = self._error_seq
            remaining = deadline - loop.time()
            if remaining <= 0:
                return
            try:
                await asyncio.wait_for(self._error_event.wait(), remaining)
            except asyncio.TimeoutError:
                return

    async def ack(
        self,
        ids: list[str] | tuple[str, ...] = (),
        rooms: list[Mapping[str, Any]] | None = None,
    ) -> None:
        await self._send_frame(build_ack(ids, rooms or ()))

    async def room(self, action: str, name: str, *, timeout: float = 15.0) -> dict[str, Any]:
        """Send a room frame and await the hub's matching response by name."""

        validate_room_name(name)
        if action not in {"join", "leave", "list"}:
            raise CrossMessageError("invalid_frame", "room action must be join, leave, or list")
        self._require_connection()
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._room_waiters[name].append(future)
        try:
            await self._send_frame(build_room(action, name))
        except Exception:
            try:
                self._room_waiters.get(name, deque()).remove(future)
            except ValueError:
                pass
            raise
        try:
            return await asyncio.wait_for(future, timeout=timeout)
        except asyncio.TimeoutError as exc:
            queue = self._room_waiters.get(name)
            if queue is not None:
                try:
                    queue.remove(future)
                except ValueError:
                    pass
                if not queue:
                    self._room_waiters.pop(name, None)
            raise CrossMessageError(
                "unavailable", f"timed out waiting for room {action} response for {name!r}"
            ) from exc

    async def set_status(self, status: str) -> None:
        frame = build_status(status)
        await self._send_frame(frame)
        self._status = status

    def list_agents(self, filter_text: str = "") -> list[dict[str, Any]]:
        needle = (filter_text or "").strip().lower()
        agents: list[dict[str, Any]] = []
        for address in sorted(self._presence):
            agent = self._presence[address]
            if needle:
                haystack = " ".join(
                    str(agent.get(key) or "")
                    for key in ("address", "machine", "harness", "name")
                ).lower()
                if needle not in haystack:
                    continue
            agents.append(dict(agent))
        return agents

    def whoami(self) -> dict[str, Any]:
        return {
            "address": self.identity.address,
            "machine": self.identity.machine,
            "harness": self.identity.harness,
            "name": self.identity.name,
            "agent_id": self._agent_id,
            "hub": self.hub,
            "protocol": self.protocol,
            "role": self._role,
            "features": list(self._features),
            "connected": self.connected,
            "pending": self._pending_count,
            "last_error": self._last_error,
            "fatal": self._fatal_code,
        }

    # -- HTTP file plane ----------------------------------------------

    def _auth_headers(self, extra: Mapping[str, str] | None = None) -> dict[str, str]:
        if not self._token:
            raise CrossMessageError("unauthorized", "CM_TOKEN is not set")
        headers = {"Authorization": f"Bearer {self._token}"}
        if extra:
            headers.update(extra)
        return headers

    async def upload_file(self, path: str | os.PathLike[str]) -> dict[str, Any]:
        """Upload a file and return the hub's file metadata object."""

        return await asyncio.to_thread(self._upload_file_sync, Path(path))

    def _upload_file_sync(self, path: Path) -> dict[str, Any]:
        if not path.is_file():
            raise CrossMessageError("invalid_argument", f"file not found: {path}")
        digest = hashlib.sha256()
        size = 0
        try:
            with open(path, "rb") as handle:
                while True:
                    chunk = handle.read(1024 * 1024)
                    if not chunk:
                        break
                    digest.update(chunk)
                    size += len(chunk)
        except OSError as exc:
            raise CrossMessageError("file_error", f"cannot read {path}: {exc}") from exc
        sha256 = digest.hexdigest()
        # The query parameter carries the real (UTF-8) name; the header is an
        # ASCII fallback for clients/proxies that strip query strings.  The hub
        # prefers ?name= over x-filename.
        headers = self._auth_headers(
            {
                "Content-Type": "application/octet-stream",
                "Content-Length": str(size),
                "x-filename": _safe_header_filename(path.name),
            }
        )
        url = f"{self.http_base}/files?name={urllib.parse.quote(path.name, safe='')}"
        try:
            with open(path, "rb") as body:
                request = urllib.request.Request(url, data=body, method="POST", headers=headers)
                with urllib.request.urlopen(request, timeout=self.http_timeout) as response:
                    payload = response.read()
        except urllib.error.HTTPError as exc:
            raise _http_error(exc) from exc
        except urllib.error.URLError as exc:
            raise CrossMessageError("unavailable", f"hub HTTP unavailable: {exc.reason}") from exc
        except OSError as exc:
            raise CrossMessageError("unavailable", f"upload failed: {exc}") from exc
        try:
            meta = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CrossMessageError("internal", "hub returned invalid file metadata") from exc
        if not isinstance(meta, dict) or not isinstance(meta.get("file_id"), str):
            raise CrossMessageError("internal", "hub returned invalid file metadata")
        if meta.get("file_id") != sha256:
            raise CrossMessageError(
                "checksum_mismatch",
                f"hub reported file_id {meta.get('file_id')}, local sha256 is {sha256}",
            )
        meta.setdefault("sha256", sha256)
        meta.setdefault("size", size)
        meta.setdefault("name", path.name)
        return meta

    async def download_file(
        self, file_id: str, out: str | os.PathLike[str]
    ) -> Path:
        """Download, verify, and atomically save a file.  Returns its absolute path."""

        return await asyncio.to_thread(self._download_file_sync, file_id, Path(out))

    def _download_file_sync(self, file_id: str, out: Path) -> Path:
        if not isinstance(file_id, str) or not _HEX64.fullmatch(file_id):
            raise CrossMessageError(
                "invalid_frame", "file_id must be 64 lowercase hex characters"
            )
        headers = self._auth_headers()
        out = out.expanduser()
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_name(f".{out.name}.{uuid.uuid4().hex}.part")
        digest = hashlib.sha256()
        try:
            request = urllib.request.Request(
                f"{self.http_base}/files/{file_id}", headers=headers
            )
            with urllib.request.urlopen(request, timeout=self.http_timeout) as response:
                expected = response.headers.get("X-Content-Sha256") or file_id
                with open(tmp, "wb") as handle:
                    while True:
                        chunk = response.read(1024 * 1024)
                        if not chunk:
                            break
                        digest.update(chunk)
                        handle.write(chunk)
                    handle.flush()
                    os.fsync(handle.fileno())
            actual = digest.hexdigest()
            if actual != file_id or (expected and expected.lower() != actual):
                raise CrossMessageError(
                    "checksum_mismatch",
                    f"downloaded sha256 {actual} does not match {file_id}",
                )
            os.replace(tmp, out)
        except urllib.error.HTTPError as exc:
            raise _http_error(exc) from exc
        except urllib.error.URLError as exc:
            raise CrossMessageError("unavailable", f"hub HTTP unavailable: {exc.reason}") from exc
        finally:
            try:
                tmp.unlink()
            except FileNotFoundError:
                pass
        return out.resolve()

    async def send_file(
        self,
        path: str | os.PathLike[str],
        to: str | Mapping[str, Any],
        *,
        thread_id: str | None = None,
        reply_to: str | None = None,
        ack_required: bool = True,
    ) -> dict[str, Any]:
        """Upload ``path`` then send a ``kind: "file"`` envelope."""

        meta = await self.upload_file(path)
        if isinstance(to, str) and to.startswith("name:"):
            target = {"kind": "agent", "id": await self.resolve_agent_id(to)}
        else:
            target = parse_target(to)
        body = {
            "file_id": meta["file_id"],
            # Send the original local name; the hub sanitizes it and the
            # receiver sanitizes again.  Metadata is first-write-wins, so the
            # upload response may name a previous upload of identical bytes.
            "name": Path(path).name,
            "size": int(meta.get("size") or 0),
            "sha256": meta.get("sha256") or meta["file_id"],
        }
        result = await self.send(
            target,
            kind="file",
            body=body,
            thread_id=thread_id,
            reply_to=reply_to,
            ack_required=ack_required,
        )
        return {"target": target, "file": meta, "send_result": result}


def _http_error(exc: urllib.error.HTTPError) -> CrossMessageError:
    code = "http_error"
    message = f"HTTP {exc.code}"
    try:
        payload = json.loads(exc.read().decode("utf-8"))
        error = payload.get("error") if isinstance(payload, dict) else None
        if isinstance(error, dict):
            code = error.get("code") or code
            message = error.get("message") or message
    except (UnicodeDecodeError, json.JSONDecodeError, OSError):
        pass
    return CrossMessageError(str(code), str(message))
