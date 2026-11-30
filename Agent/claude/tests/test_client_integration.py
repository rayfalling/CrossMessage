"""Integration tests against the real ``cm-hub`` binary.

The tests launch a hub on a free localhost port with a temporary data directory
and a random token.  Set ``CM_HUB_BIN`` to override the binary path.  If no hub
binary is present the whole module is skipped (``cargo build`` in ``Hub/``).
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import secrets
import socket
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping

import pytest

from crossmessage.client import HubClient
from crossmessage.protocol import CrossMessageError, Identity

REPO_ROOT = Path(__file__).resolve().parents[3]


def _hub_binary() -> Path | None:
    override = os.environ.get("CM_HUB_BIN")
    candidates = [Path(override)] if override else []
    candidates.extend(
        [
            REPO_ROOT / "Hub" / "target" / "debug" / "cm-hub.exe",
            REPO_ROOT / "Hub" / "target" / "debug" / "cm-hub",
            REPO_ROOT / "Hub" / "target" / "release" / "cm-hub.exe",
            REPO_ROOT / "Hub" / "target" / "release" / "cm-hub",
        ]
    )
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return None


HUB_BIN = _hub_binary()
pytestmark = pytest.mark.skipif(HUB_BIN is None, reason="cm-hub binary is not built")


@dataclass
class HubFixture:
    base_url: str
    ws_url: str
    token: str
    port: int


class Collector:
    """Collects ``msg`` envelopes delivered to a client."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    def __call__(self, msg: Mapping[str, Any]) -> None:
        self.queue.put_nowait(dict(msg))

    async def get(self, timeout: float = 10.0) -> dict[str, Any]:
        return await asyncio.wait_for(self.queue.get(), timeout)


def _free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def _wait_for_health(base_url: str, process: subprocess.Popen[bytes], timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            pytest.fail(f"hub exited during startup with code {process.returncode}")
        try:
            with urllib.request.urlopen(f"{base_url}/health", timeout=1.0) as response:
                if response.status == 200:
                    return
        except (urllib.error.URLError, OSError) as exc:
            last_error = exc
        time.sleep(0.05)
    pytest.fail(f"hub did not become healthy: {last_error}")


def _start_hub(binary: Path, port: int, data_dir: Path, token: str) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [
            str(binary),
            "--bind",
            f"127.0.0.1:{port}",
            "--data-dir",
            str(data_dir),
            "--token",
            token,
        ],
        cwd=str(REPO_ROOT),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _stop_process(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


@pytest.fixture()
def hub(tmp_path: Path) -> HubFixture:
    assert HUB_BIN is not None
    port = _free_port()
    token = "test-" + secrets.token_hex(16)
    data_dir = tmp_path / "hub-data"
    process = _start_hub(HUB_BIN, port, data_dir, token)
    base_url = f"http://127.0.0.1:{port}"
    try:
        _wait_for_health(base_url, process)
        yield HubFixture(
            base_url=base_url,
            ws_url=f"ws://127.0.0.1:{port}",
            token=token,
            port=port,
        )
    finally:
        _stop_process(process)


@pytest.fixture()
async def make_client(hub: HubFixture) -> Any:
    created: list[HubClient] = []

    async def factory(
        name: str,
        on_message: Callable[[Mapping[str, Any]], Any] | None = None,
        *,
        harness: str = "claude-code",
        machine: str = "test-machine",
        confirm_timeout: float = 0.0,
        protocol: int = 2,
    ) -> HubClient:
        identity = Identity(machine=machine, harness=harness, name=name)
        client = HubClient(
            hub.ws_url,
            hub.token,
            identity,
            on_message=on_message,
            ping_interval=5.0,
            connect_timeout=5.0,
            backoff_initial=0.1,
            backoff_max=1.0,
            send_confirm_timeout=confirm_timeout,
            # Protocol 2 exercises the revision; tests that pin v1 semantics
            # pass protocol=1 explicitly.
            protocol=protocol,
        )
        await client.start()
        await client.wait_connected(10.0)
        created.append(client)
        return client

    yield factory
    for client in reversed(created):
        await client.close()


async def test_direct_send_receive_and_ack(
    hub: HubFixture, make_client: Any
) -> None:
    received = Collector()
    beta = await make_client("beta", received)
    alpha = await make_client("alpha")

    await alpha.send(beta.identity.address, "hello beta")

    envelope = await received.get()
    assert envelope["body"] == {"text": "hello beta"}
    assert envelope["from"] == alpha.identity.address
    assert envelope["kind"] == "text"
    assert envelope["ack_required"] is True
    assert isinstance(envelope["seq"], int)

    await beta.ack([envelope["id"]])
    await asyncio.sleep(0.3)
    await beta.close()

    beta_again = await make_client("beta", Collector())
    assert beta_again.pending_count == 0


async def test_room_join_send_and_cursor_replay(
    hub: HubFixture, make_client: Any
) -> None:
    alpha = await make_client("alpha")
    received = Collector()
    beta = await make_client("beta", received)

    joined = await alpha.room("join", "build")
    assert joined["action"] == "joined"
    assert alpha.identity.address in joined["members"]

    joined = await beta.room("join", "build")
    assert set(joined["members"]) >= {alpha.identity.address, beta.identity.address}

    await alpha.send("room:build", "build is green", kind="notice", thread_id="build-77")

    envelope = await received.get()
    assert envelope["to"] == {"kind": "room", "name": "build"}
    assert envelope["body"] == {"text": "build is green"}
    assert envelope["ack_required"] is True
    assert envelope["thread_id"] == "build-77"

    # Without an ack the room cursor stays behind and the message is replayed.
    await beta.close()
    replay_collector = Collector()
    beta_replay = await make_client("beta", replay_collector)
    replay = await replay_collector.get()
    assert replay["id"] == envelope["id"]
    assert replay["seq"] == envelope["seq"]
    assert beta_replay.pending_count >= 1

    await beta_replay.ack(rooms=[{"name": "build", "seq": replay["seq"]}])
    await asyncio.sleep(0.3)
    await beta_replay.close()

    quiet = Collector()
    beta_after_ack = await make_client("beta", quiet)
    await asyncio.sleep(0.5)
    assert beta_after_ack.pending_count == 0
    assert quiet.queue.empty()


async def test_file_upload_download_sha256(
    hub: HubFixture, make_client: Any, tmp_path: Path
) -> None:
    received = Collector()
    beta = await make_client("beta", received)
    alpha = await make_client("alpha")

    payload = os.urandom(8192)
    source = tmp_path / "payload.bin"
    source.write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()

    sent = await alpha.send_file(source, beta.identity.address)
    assert sent["file"]["file_id"] == digest

    envelope = await received.get()
    assert envelope["kind"] == "file"
    body = envelope["body"]
    assert body["file_id"] == digest
    assert body["sha256"] == digest
    assert body["size"] == len(payload)
    assert body["name"] == "payload.bin"

    destination = tmp_path / "downloads" / "copy.bin"
    saved = await beta.download_file(body["file_id"], destination)
    assert saved == destination.resolve()
    assert saved.read_bytes() == payload
    assert hashlib.sha256(saved.read_bytes()).hexdigest() == digest

    with pytest.raises(CrossMessageError):
        await beta.download_file("not-a-sha256", tmp_path / "bad.bin")


async def test_reconnect_identity_and_offline_replay(
    hub: HubFixture, make_client: Any
) -> None:
    alpha = await make_client("alpha")
    agent_id = alpha.agent_id
    assert isinstance(agent_id, str)
    await alpha.close()

    beta = await make_client("beta")
    # An id target resolves while the agent is offline and is stored until ack.
    await beta.send({"kind": "agent", "id": agent_id}, "while you were away")

    received = Collector()
    alpha_again = await make_client("alpha", received)
    assert alpha_again.agent_id == agent_id
    assert alpha_again.pending_count == 1
    envelope = await received.get()
    assert envelope["body"] == {"text": "while you were away"}

    await alpha_again.ack([envelope["id"]])
    await asyncio.sleep(0.3)
    await alpha_again.close()

    alpha_final = await make_client("alpha")
    assert alpha_final.agent_id == agent_id
    assert alpha_final.pending_count == 0


async def test_presence_listing(hub: HubFixture, make_client: Any) -> None:
    alpha = await make_client("alpha")
    beta = await make_client("beta")
    await asyncio.sleep(0.2)

    addresses = {agent["address"] for agent in alpha.list_agents()}
    assert alpha.identity.address in addresses
    assert beta.identity.address in addresses

    filtered = alpha.list_agents("beta")
    assert [agent["name"] for agent in filtered] == ["beta"]



async def test_non_ascii_filename_preserved(
    hub: HubFixture, make_client: Any, tmp_path: Path
) -> None:
    received = Collector()
    beta = await make_client("beta", received)
    alpha = await make_client("alpha")

    filename = "测试.txt"
    content = "中文文件内容"
    source = tmp_path / filename
    source.write_text(content, encoding="utf-8")
    digest = hashlib.sha256(source.read_bytes()).hexdigest()

    meta = await alpha.upload_file(source)
    assert meta["name"] == filename
    assert meta["file_id"] == digest
    assert meta["sha256"] == digest

    sent = await alpha.send_file(source, beta.identity.address)
    assert sent["file"]["file_id"] == digest

    envelope = await received.get()
    assert envelope["kind"] == "file"
    assert envelope["body"]["name"] == filename
    assert envelope["body"]["file_id"] == digest

    saved = await beta.download_file(digest, tmp_path / "下载.bin")
    assert saved.read_text(encoding="utf-8") == content


async def test_debug_logging_does_not_leak_token(
    hub: HubFixture, make_client: Any, capsys
) -> None:
    import logging

    from crossmessage.mcp_server import configure_logging

    configure_logging(logging.DEBUG)
    alpha = await make_client("alpha")
    await alpha.set_status("busy")
    await asyncio.sleep(0.2)

    captured = capsys.readouterr()
    assert hub.token not in captured.err
    assert hub.token not in captured.out


async def test_application_pings_receive_pongs(hub: HubFixture) -> None:
    identity = Identity(machine="test-machine", harness="claude-code", name="pinger")
    client = HubClient(
        hub.ws_url,
        hub.token,
        identity,
        ping_interval=0.05,
        pong_timeout=0.5,
        connect_timeout=5.0,
        protocol=1,
    )
    await client.start()
    try:
        await client.wait_connected(10.0)
        await asyncio.sleep(0.25)
        assert client.connected is True
        assert client.last_pong_ts is not None
    finally:
        await client.close()


async def test_client_reconnects_after_hub_restart(tmp_path: Path) -> None:
    assert HUB_BIN is not None
    port = _free_port()
    token = "restart-" + secrets.token_hex(16)
    data_dir = tmp_path / "hub-data"
    base_url = f"http://127.0.0.1:{port}"
    process = _start_hub(HUB_BIN, port, data_dir, token)
    identity = Identity(machine="test-machine", harness="claude-code", name="restarting")
    client = HubClient(
        f"ws://127.0.0.1:{port}",
        token,
        identity,
        ping_interval=5.0,
        connect_timeout=2.0,
        backoff_initial=0.05,
        backoff_max=0.2,
        protocol=1,
    )
    restarted: subprocess.Popen[bytes] | None = None
    try:
        _wait_for_health(base_url, process)
        await client.start()
        await client.wait_connected(10.0)
        agent_id = client.agent_id
        first_generation = client.connection_generation

        _stop_process(process)
        restarted = _start_hub(HUB_BIN, port, data_dir, token)
        _wait_for_health(base_url, restarted)

        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if (
                client.connected
                and client.connection_generation > first_generation
                and client.agent_id == agent_id
            ):
                break
            await asyncio.sleep(0.05)
        else:
            pytest.fail("client did not reconnect to the restarted hub")
        assert client.agent_id == agent_id
    finally:
        _stop_process(process)
        if restarted is not None:
            _stop_process(restarted)
        await client.close()


async def test_send_unknown_agent_id_fails_with_confirmed_error(
    hub: HubFixture, make_client: Any
) -> None:
    alpha = await make_client("alpha", confirm_timeout=2.0)
    unknown = str(uuid.uuid4())

    with pytest.raises(CrossMessageError) as info:
        await alpha.send(f"id:{unknown}", "hello")

    assert info.value.code == "unknown_agent"


async def test_send_offline_address_fails_with_confirmed_error(
    hub: HubFixture, make_client: Any
) -> None:
    beta = await make_client("beta", confirm_timeout=0.0, protocol=1)
    address = beta.identity.address
    await beta.close()

    alpha = await make_client("alpha", confirm_timeout=2.0, protocol=1)
    with pytest.raises(CrossMessageError) as info:
        await alpha.send(address, "hello")

    assert info.value.code == "unknown_agent"


async def test_send_room_not_joined_fails_with_confirmed_error(
    hub: HubFixture, make_client: Any
) -> None:
    alpha = await make_client("alpha", confirm_timeout=2.0)

    with pytest.raises(CrossMessageError) as info:
        await alpha.send("room:missing", "hello")

    assert info.value.code == "not_joined"


async def test_send_by_id_stores_for_offline_agent_and_replays(
    hub: HubFixture, make_client: Any
) -> None:
    beta = await make_client("beta", confirm_timeout=0.0)
    beta_id = beta.agent_id
    assert beta_id is not None
    await beta.close()

    alpha = await make_client("alpha", confirm_timeout=1.0)
    # No online match for an id target: the hub stores the message.
    await alpha.send(f"id:{beta_id}", "offline hello")

    received = Collector()
    beta_again = await make_client("beta", received, confirm_timeout=0.0)
    envelope = await received.get()
    assert envelope["body"] == {"text": "offline hello"}
    assert envelope["from"] == alpha.identity.address
    await beta_again.ack([envelope["id"]])
