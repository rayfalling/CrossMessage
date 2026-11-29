//! The JSON fixtures under `protocol/fixtures/` must stay parseable by the
//! Rust types. This is the consistency check between docs and implementation.

use crossmessage_hub::protocol::{
    AgentStatus, Body, ClientFrame, Codec, Envelope, RoomAction, ServerFrame, To,
};

fn parse_client(text: &str) -> ClientFrame {
    serde_json::from_str(text).expect("client fixture parses")
}

fn parse_server(text: &str) -> ServerFrame {
    serde_json::from_str(text).expect("server fixture parses")
}

#[test]
fn hello_fixture_parses() {
    let frame = parse_client(include_str!("../../protocol/fixtures/hello.json"));
    match frame {
        ClientFrame::Hello(hello) => {
            assert_eq!(hello.protocol, 1);
            assert_eq!(hello.codecs, vec!["json", "msgpack"]);
            assert_eq!(hello.agent.address(), "workstation-01/claude-code/builder");
            assert_eq!(hello.agent.port, Some(0));
        }
        other => panic!("unexpected frame: {other:?}"),
    }
}

#[test]
fn send_direct_fixture_parses() {
    let frame = parse_client(include_str!("../../protocol/fixtures/send-direct.json"));
    match frame {
        ClientFrame::Send { msg, .. } => {
            assert!(msg.ack_required);
            match msg.to {
                To::Agent {
                    id: Some(_),
                    name: None,
                } => {}
                other => panic!("unexpected target: {other:?}"),
            }
            assert!(matches!(msg.body, Body::Text(_)));
        }
        other => panic!("unexpected frame: {other:?}"),
    }
}

#[test]
fn envelope_fixtures_parse() {
    let direct = envelope_from(include_str!("../../protocol/fixtures/msg-direct.json"));
    assert_eq!(direct.seq, 43);
    assert_eq!(direct.from, "workstation-01/claude-code/builder");

    let room = envelope_from(include_str!("../../protocol/fixtures/msg-room.json"));
    assert_eq!(room.seq, 12);
    assert_eq!(
        room.to,
        To::Room {
            name: "build".to_string()
        }
    );
    assert_eq!(room.thread_id.as_deref(), Some("build-77"));

    let file = envelope_from(include_str!("../../protocol/fixtures/msg-file.json"));
    match &file.body {
        Body::File(body) => {
            assert_eq!(body.name, "patch.diff");
            assert_eq!(body.size, 4096);
            assert_eq!(body.file_id, body.sha256);
            assert_eq!(body.sha256.len(), 64);
        }
        other => panic!("unexpected body: {other:?}"),
    }
}

#[test]
fn error_fixture_parses() {
    match parse_server(include_str!("../../protocol/fixtures/error.json")) {
        ServerFrame::Error { code, .. } => {
            assert_eq!(code, crossmessage_hub::error::ErrorCode::UnknownAgent);
        }
        other => panic!("unexpected frame: {other:?}"),
    }
}

#[test]
fn client_frame_fixtures_parse() {
    match parse_client(include_str!("../../protocol/fixtures/client-ack.json")) {
        ClientFrame::Ack { ids, rooms } => {
            assert_eq!(ids.len(), 1);
            assert_eq!(rooms[0].name, "build");
            assert_eq!(rooms[0].seq, 12);
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    match parse_client(include_str!("../../protocol/fixtures/client-room.json")) {
        ClientFrame::Room { action, name } => {
            assert_eq!(action, RoomAction::Join);
            assert_eq!(name, "build");
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    match parse_client(include_str!("../../protocol/fixtures/client-status.json")) {
        ClientFrame::Status { status } => assert_eq!(status, AgentStatus::Busy),
        other => panic!("unexpected frame: {other:?}"),
    }
    match parse_client(include_str!("../../protocol/fixtures/client-ping.json")) {
        ClientFrame::Ping { ts } => assert_eq!(ts, 1_763_912_945_123),
        other => panic!("unexpected frame: {other:?}"),
    }
}

#[test]
fn file_meta_fixture_parses() {
    let meta: serde_json::Value =
        serde_json::from_str(include_str!("../../protocol/fixtures/file-meta.json"))
            .expect("file meta fixture parses");
    assert_eq!(meta["file_id"], meta["sha256"]);
    assert_eq!(meta["name"], "patch.diff");
    assert_eq!(meta["size"], 4096);
}

#[test]
fn server_frame_fixtures_parse() {
    for raw in [
        include_str!("../../protocol/fixtures/welcome.json"),
        include_str!("../../protocol/fixtures/presence.json"),
        include_str!("../../protocol/fixtures/room.json"),
        include_str!("../../protocol/fixtures/room-left.json"),
        include_str!("../../protocol/fixtures/room-list.json"),
        include_str!("../../protocol/fixtures/pong.json"),
        include_str!("../../protocol/fixtures/ack.json"),
    ] {
        let _: ServerFrame = parse_server(raw);
    }

    match parse_server(include_str!("../../protocol/fixtures/welcome.json")) {
        ServerFrame::Welcome {
            agent_id,
            codec,
            agents,
            pending,
            ..
        } => {
            assert_eq!(agent_id.to_string(), "0192f3a4-3333-7abc-8def-0123456789ab");
            assert_eq!(codec, crossmessage_hub::protocol::Codec::Json);
            assert_eq!(pending, 2);
            assert_eq!(agents[0].address, "workstation-01/claude-code/builder");
            assert_eq!(agents[0].name, "builder");
            assert_eq!(agents[0].port, Some(0));
        }
        other => panic!("unexpected frame: {other:?}"),
    }

    match parse_server(include_str!("../../protocol/fixtures/room.json")) {
        ServerFrame::Room {
            action, members, ..
        } => {
            assert_eq!(
                action,
                crossmessage_hub::protocol::RoomResponseAction::Joined
            );
            assert_eq!(members.len(), 2);
        }
        other => panic!("unexpected frame: {other:?}"),
    }

    match parse_server(include_str!("../../protocol/fixtures/room-left.json")) {
        ServerFrame::Room { action, .. } => {
            assert_eq!(action, crossmessage_hub::protocol::RoomResponseAction::Left);
        }
        other => panic!("unexpected frame: {other:?}"),
    }
    match parse_server(include_str!("../../protocol/fixtures/room-list.json")) {
        ServerFrame::Room { action, .. } => {
            assert_eq!(action, crossmessage_hub::protocol::RoomResponseAction::List);
        }
        other => panic!("unexpected frame: {other:?}"),
    }
}

#[test]
fn server_frames_roundtrip_msgpack() {
    let frame = parse_server(include_str!("../../protocol/fixtures/msg-file.json"));
    let bytes = Codec::MsgPack.encode(&frame).expect("encode");
    let decoded: ServerFrame = Codec::MsgPack.decode(&bytes).expect("decode");
    match decoded {
        ServerFrame::Msg { msg } => {
            assert!(matches!(msg.body, Body::File(_)));
        }
        other => panic!("unexpected frame: {other:?}"),
    }
}

fn envelope_from(text: &str) -> Envelope {
    match parse_server(text) {
        ServerFrame::Msg { msg } => msg,
        other => panic!("unexpected frame: {other:?}"),
    }
}
