"""Unit tests for protocol v1 target/address/room validation and framing."""

from __future__ import annotations

import json

import pytest

from crossmessage.protocol import (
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
    codecs_from_env,
    decode_frame,
    derive_agent_name,
    encode_frame,
    format_envelope,
    identity_from_env,
    parse_target,
    protocol_from_env,
    requested_role_from_env,
    session_id_from_env,
    validate_address,
    validate_component,
    validate_room_name,
)


class TestTargets:
    def test_broadcast(self) -> None:
        assert parse_target("broadcast") == {"kind": "broadcast"}

    def test_room(self) -> None:
        assert parse_target("room:build") == {"kind": "room", "name": "build"}

    def test_full_agent_address(self) -> None:
        target = parse_target("workstation-01/claude-code/builder")
        assert target == {"kind": "agent", "name": "workstation-01/claude-code/builder"}

    def test_agent_id(self) -> None:
        agent_id = "0192f3a4-1111-7abc-8def-0123456789ab"
        assert parse_target(f"id:{agent_id}") == {"kind": "agent", "id": agent_id}
        assert parse_target(f"id:{agent_id.upper()}") == {
            "kind": "agent",
            "id": agent_id,
        }

    @pytest.mark.parametrize(
        "target", ["id:", "id:not-a-uuid", "id:../../etc/passwd", "id:  "]
    )
    def test_malformed_agent_id_rejected(self, target: str) -> None:
        with pytest.raises(CrossMessageError):
            parse_target(target)

    @pytest.mark.parametrize("short", ["builder", "claude-code/builder", "a/b/c/d"])
    def test_short_or_malformed_name_rejected(self, short: str) -> None:
        with pytest.raises(CrossMessageError) as info:
            parse_target(short)
        assert info.value.code == "invalid_address"

    @pytest.mark.parametrize("room", ["room:", "room:..", "room:CON", "room:bad name"])
    def test_malformed_room_rejected(self, room: str) -> None:
        with pytest.raises(CrossMessageError):
            parse_target(room)

    def test_mapping_targets(self) -> None:
        agent_id = "0192f3a4-1111-7abc-8def-0123456789ab"
        assert parse_target({"kind": "agent", "id": agent_id}) == {
            "kind": "agent",
            "id": agent_id,
        }
        with pytest.raises(CrossMessageError):
            parse_target({"kind": "agent", "id": "not-a-uuid"})
        assert parse_target({"kind": "room", "name": "build"}) == {
            "kind": "room",
            "name": "build",
        }
        assert parse_target({"kind": "broadcast"}) == {"kind": "broadcast"}

    def test_empty_target(self) -> None:
        with pytest.raises(CrossMessageError):
            parse_target("")


class TestAddressValidation:
    def test_valid(self) -> None:
        assert validate_address("m/h/n") == ("m", "h", "n")

    @pytest.mark.parametrize(
        "address",
        [
            "",
            "onlyname",
            "machine/harness",
            "machine/harness/name/extra",
            "machine/harness/na me",
            "machine/harness/na\tme",
            "machine/harness/na\\me",
            "machine//name",
            "machine/harness/" + "x" * 65,
            "machine/harness/" + "x" * 200,
        ],
    )
    def test_invalid(self, address: str) -> None:
        with pytest.raises(CrossMessageError):
            validate_address(address)

    def test_dot_components_rejected(self) -> None:
        for value in (".", ".."):
            with pytest.raises(CrossMessageError):
                validate_component(value)
        with pytest.raises(CrossMessageError):
            Identity(".", "claude-code", "agent")
        with pytest.raises(CrossMessageError):
            Identity("machine", "claude-code", "..")

    def test_format_and_control_characters_rejected(self) -> None:
        with pytest.raises(CrossMessageError):
            validate_component("na​me")  # zero-width space (Cf)
        with pytest.raises(CrossMessageError):
            validate_component("na\x00me")  # control

    def test_identity_address(self) -> None:
        assert Identity("m", "h", "n").address == "m/h/n"


class TestRoomValidation:
    @pytest.mark.parametrize("name", ["build", "a.b-c_d", "A1", "x" * 128, ".hidden"])
    def test_valid(self, name: str) -> None:
        assert validate_room_name(name) == name

    @pytest.mark.parametrize(
        "name",
        [
            "",
            ".",
            "..",
            "build.",
            "build/x",
            "bad name",
            "x" * 129,
            "CON",
            "con.txt",
            "PRN.log",
            "AUX",
            "NUL",
            "COM1",
            "com9.release",
            "LPT1",
            "lpt9.txt",
            "COM0",
        ],
    )
    def test_invalid(self, name: str) -> None:
        if name == "COM0":
            # COM0 is not a reserved Windows device name.
            assert validate_room_name(name) == name
            return
        with pytest.raises(CrossMessageError):
            validate_room_name(name)


class TestFrameBuilders:
    def test_hello(self) -> None:
        identity = Identity("m", "claude-code", "builder", cwd="/work")
        hello = build_hello("s3cret", identity, protocol=PROTOCOL_VERSION_V2)
        assert hello["t"] == "hello"
        assert hello["protocol"] == PROTOCOL_VERSION_V2
        assert hello["token"] == "s3cret"
        assert hello["codecs"] == ["json"]
        assert "credential" not in hello
        assert "requested_role" not in hello
        assert hello["agent"]["machine"] == "m"
        assert hello["agent"]["harness"] == "claude-code"
        assert hello["agent"]["name"] == "builder"
        assert hello["agent"]["cwd"] == "/work"
        assert hello["agent"]["port"] == 0
        assert hello["agent"]["caps"] == ["file"]

    def test_v1_hello(self) -> None:
        identity = Identity("m", "claude-code", "builder")
        hello = build_hello(
            "s3cret",
            identity,
            protocol=PROTOCOL_VERSION,
            codecs=["msgpack", "json"],
            agent_id="0192f3a4-1111-7abc-8def-0123456789ab",
            rooms=["build"],
            session="session-1",
        )
        assert hello["protocol"] == PROTOCOL_VERSION
        assert hello["codecs"] == ["json"]
        assert hello["token"] == "s3cret"
        # v1 has no id claim, rooms, or session binding.
        assert "id" not in hello["agent"]
        assert "rooms" not in hello["agent"]
        assert "session" not in hello["agent"]

    def test_v2_hello_uses_token_and_optional_fields(self) -> None:
        identity = Identity("m", "claude-code", "builder", cwd="/work")
        hello = build_hello(
            "cm2_secret",
            identity,
            protocol=PROTOCOL_VERSION_V2,
            codecs=["msgpack", "json"],
            agent_id="0192f3a4-1111-7abc-8def-0123456789ab",
            rooms=["build"],
            session="session-1",
            session_secret="proof-1",
            requested_role="member",
        )
        assert hello["protocol"] == PROTOCOL_VERSION_V2
        assert hello["token"] == "cm2_secret"
        assert "credential" not in hello
        assert hello["requested_role"] == "member"
        assert hello["agent"]["id"] == "0192f3a4-1111-7abc-8def-0123456789ab"
        assert hello["agent"]["rooms"] == ["build"]
        assert hello["agent"]["session"] == "session-1"
        assert hello["agent"]["session_secret"] == "proof-1"
        assert hello["agent"]["cwd"] == "/work"

    def test_v2_hello_rejects_bad_requested_role(self) -> None:
        with pytest.raises(CrossMessageError):
            build_hello(
                "cm2_secret",
                Identity("m", "h", "n"),
                requested_role="admin",
            )

    def test_hello_requires_token(self) -> None:
        with pytest.raises(CrossMessageError):
            build_hello("", Identity("m", "h", "n"))
        with pytest.raises(CrossMessageError):
            build_hello("", Identity("m", "h", "n"), protocol=PROTOCOL_VERSION)

    def test_protocol_from_env(self) -> None:
        assert protocol_from_env({}) == PROTOCOL_VERSION_V2
        assert protocol_from_env({"CM_PROTOCOL": "2"}) == PROTOCOL_VERSION_V2
        assert protocol_from_env({"CM_PROTOCOL": "1"}) == PROTOCOL_VERSION
        with pytest.raises(CrossMessageError):
            protocol_from_env({"CM_PROTOCOL": "3"})

    def test_requested_role_from_env(self) -> None:
        assert requested_role_from_env({}) is None
        assert (
            requested_role_from_env({"CM_REQUESTED_ROLE": "member"}) == "member"
        )
        assert (
            requested_role_from_env({"CLAUDE_CODE_SESSION_KIND": "bg"})
            == "member"
        )
        assert (
            requested_role_from_env(
                {"CM_REQUESTED_ROLE": "leader", "CLAUDE_CODE_SESSION_KIND": "daemon"}
            )
            == "member"
        )
        assert (
            requested_role_from_env(
                {"CM_REQUESTED_ROLE": "leader", "CLAUDE_CODE_SESSION_KIND": "main"}
            )
            == "leader"
        )
        with pytest.raises(CrossMessageError):
            requested_role_from_env({"CM_REQUESTED_ROLE": "admin"})

    def test_session_id_from_env(self) -> None:
        assert session_id_from_env({}) is None
        assert session_id_from_env({"CM_SESSION_ID": " s1 "}) == "s1"
        assert (
            session_id_from_env({"CLAUDE_CODE_SESSION_ID": "claude-s1"})
            == "claude-s1"
        )
        assert (
            session_id_from_env(
                {"CM_SESSION_ID": "cm-s1", "CLAUDE_CODE_SESSION_ID": "claude-s1"}
            )
            == "cm-s1"
        )

    def test_codecs_follow_protocol(self) -> None:
        assert codecs_from_env({}, protocol=PROTOCOL_VERSION_V2) == [
            "msgpack",
            "json",
        ]
        assert codecs_from_env({}, protocol=PROTOCOL_VERSION) == ["json"]
        assert codecs_from_env(
            {"CM_CODEC": "json"}, protocol=PROTOCOL_VERSION_V2
        ) == ["json"]

    def test_v2_frames(self) -> None:
        rename = build_rename("builder-2", request_id="r-1")
        assert rename == {"t": "rename", "request_id": "r-1", "name": "builder-2"}
        lookup = build_lookup("builder", machine="m1", limit=9, since=1, until=2)
        assert lookup["t"] == "lookup"
        assert lookup["name"] == "builder"
        assert lookup["machine"] == "m1"
        assert lookup["limit"] == 9

    def test_msgpack_roundtrip_matches_json(self) -> None:
        frame = build_send(
            target={"kind": "agent", "id": "0192f3a4-1111-7abc-8def-0123456789ab"},
            text="hello",
            request_id="s-1",
        )
        encoded = encode_frame(frame, "msgpack")
        assert isinstance(encoded, bytes)
        assert decode_frame(encoded, "msgpack") == frame
        assert decode_frame(encode_frame(frame, "json"), "json") == frame

    def test_text_send(self) -> None:
        frame = build_send(
            target={"kind": "agent", "name": "m/h/n"},
            text="hello",
            thread_id="t1",
            reply_to="r1",
        )
        assert frame["t"] == "send"
        msg = frame["msg"]
        assert msg["to"] == {"kind": "agent", "name": "m/h/n"}
        assert msg["kind"] == "text"
        assert msg["body"] == {"text": "hello"}
        assert msg["thread_id"] == "t1"
        assert msg["reply_to"] == "r1"
        assert msg["expires_at"] is None
        assert msg["ack_required"] is True
        for assigned in ("id", "seq", "from", "from_id", "sent_at"):
            assert assigned not in msg

    def test_file_send(self) -> None:
        digest = "a" * 64
        frame = build_send(
            target={"kind": "room", "name": "build"},
            kind="file",
            body={"file_id": digest, "name": "x.bin", "size": 3, "sha256": digest},
        )
        assert frame["msg"]["body"]["file_id"] == digest

    def test_file_send_rejects_mismatched_digest(self) -> None:
        with pytest.raises(CrossMessageError):
            build_send(
                target={"kind": "broadcast"},
                kind="file",
                body={"file_id": "a" * 64, "name": "x", "size": 0, "sha256": "b" * 64},
            )

    def test_text_send_requires_text_body(self) -> None:
        with pytest.raises(CrossMessageError):
            build_send(target={"kind": "broadcast"}, kind="text", body={})

    def test_unknown_kind(self) -> None:
        with pytest.raises(CrossMessageError):
            build_send(target={"kind": "broadcast"}, kind="pause", text="x")

    def test_ack(self) -> None:
        frame = build_ack(
            ["0192f3a4-2222-7abc-8def-0123456789ab"],
            [{"name": "build", "seq": 12}],
        )
        assert frame == {
            "t": "ack",
            "ids": ["0192f3a4-2222-7abc-8def-0123456789ab"],
            "rooms": [{"name": "build", "seq": 12}],
        }

    def test_ack_rejects_bad_id_and_seq(self) -> None:
        with pytest.raises(CrossMessageError):
            build_ack(["../../etc/passwd"])
        with pytest.raises(CrossMessageError):
            build_ack([], [{"name": "build", "seq": -1}])

    def test_ping_room_status(self) -> None:
        assert build_ping(123) == {"t": "ping", "ts": 123}
        assert build_ping()["ts"] > 0
        assert build_room("join", "build") == {"t": "room", "action": "join", "name": "build"}
        assert build_status("busy") == {"t": "status", "status": "busy"}
        with pytest.raises(CrossMessageError):
            build_room("nuke", "build")
        with pytest.raises(CrossMessageError):
            build_status("away")


class TestIdentityFromEnv:
    def test_explicit_agent(self) -> None:
        identity = identity_from_env(
            {
                "CM_MACHINE": "m",
                "CM_HARNESS": "codex",
                "CM_AGENT": "worker",
            },
            cwd="/tmp/project",
        )
        assert identity.address == "m/codex/worker"
        assert identity.cwd == "/tmp/project"

    def test_explicit_agent_with_session_id_stays_exact(self) -> None:
        identity = identity_from_env(
            {
                "CM_MACHINE": "m",
                "CM_HARNESS": "claude-code",
                "CM_AGENT": "claude-code-01a22d47",
                "CLAUDE_CODE_SESSION_ID": "session-1",
            },
            cwd="/tmp/project",
        )
        assert identity.address == "m/claude-code/claude-code-01a22d47"

    def test_derived_agent_with_session_id_gets_suffix(self) -> None:
        env = {"CM_MACHINE": "m", "CLAUDE_CODE_SESSION_ID": "session-1"}
        identity = identity_from_env(env, cwd="/tmp/project")
        base = derive_agent_name("/tmp/project")
        assert identity.name.startswith(f"{base}-")
        assert len(identity.name) == len(base) + 1 + 8
        assert identity.name != base

    def test_child_session_with_explicit_agent_gets_suffix(self) -> None:
        identity = identity_from_env(
            {
                "CM_MACHINE": "m",
                "CM_AGENT": "worker",
                "CLAUDE_CODE_SESSION_ID": "session-1",
                "CLAUDE_CODE_SESSION_KIND": "background",
            },
            cwd="/tmp/project",
        )
        assert identity.name.startswith("worker-")
        assert identity.name != "worker"

    def test_fallback_is_deterministic(self) -> None:
        env = {"CM_MACHINE": "m", "CM_HARNESS": "claude-code"}
        first = identity_from_env(env, cwd="/tmp/project")
        second = identity_from_env(env, cwd="/tmp/project")
        other = identity_from_env(env, cwd="/tmp/other")
        assert first.name == second.name == derive_agent_name("/tmp/project")
        assert first.name.startswith("claude-")
        assert len(first.name) == len("claude-") + 8
        assert other.name != first.name

    def test_invalid_agent_component(self) -> None:
        with pytest.raises(CrossMessageError):
            identity_from_env({"CM_MACHINE": "m", "CM_AGENT": "bad name"}, cwd="/tmp")
        with pytest.raises(CrossMessageError):
            identity_from_env({"CM_MACHINE": ".", "CM_AGENT": "agent"}, cwd="/tmp")
        with pytest.raises(CrossMessageError):
            identity_from_env({"CM_MACHINE": "m", "CM_AGENT": ".."}, cwd="/tmp")


class TestEnvelopeFormatting:
    def test_text_envelope_is_xml_escaped(self) -> None:
        text = format_envelope(
            {
                "id": "0192f3a4-2222-7abc-8def-0123456789ab",
                "from": "m/h/n",
                "kind": "text",
                "thread_id": "t<1>",
                "body": {"text": "use <script> & run"},
            }
        )
        assert text.startswith('<cross-agent-message from="m/h/n" kind="text"')
        assert 'thread="t&lt;1&gt;"' in text
        assert 'id="0192f3a4-2222-7abc-8def-0123456789ab"' in text
        assert "use &lt;script&gt; &amp; run" in text

    def test_file_envelope(self) -> None:
        digest = "a" * 64
        text = format_envelope(
            {
                "id": "0192f3a4-2222-7abc-8def-0123456789ab",
                "from": "m/h/n",
                "kind": "file",
                "body": {"file_id": digest, "name": "p.diff", "size": 10, "sha256": digest},
            }
        )
        assert "[file" in text
        assert 'name="p.diff"' in text
        assert f'id="{digest}"' in text
        assert 'size="10"' in text

    def test_json_round_trip_of_built_frame(self) -> None:
        frame = build_send(target={"kind": "broadcast"}, text="hi")
        assert json.loads(json.dumps(frame))["msg"]["body"]["text"] == "hi"
