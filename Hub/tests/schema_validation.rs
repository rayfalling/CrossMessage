//! Real JSON Schema validation of every fixture against the published schemas.

use jsonschema::{Registry, Resource, Validator};
use serde_json::Value;

const BASE: &str = "https://crossmessage.invalid/schema/v1/";

const SCHEMAS: &[(&str, &str)] = &[
    (
        "envelope.schema.json",
        include_str!("../../protocol/schema/envelope.schema.json"),
    ),
    (
        "hello.schema.json",
        include_str!("../../protocol/schema/hello.schema.json"),
    ),
    (
        "client-frame.schema.json",
        include_str!("../../protocol/schema/client-frame.schema.json"),
    ),
    (
        "server-frame.schema.json",
        include_str!("../../protocol/schema/server-frame.schema.json"),
    ),
    (
        "file-meta.schema.json",
        include_str!("../../protocol/schema/file-meta.schema.json"),
    ),
    (
        "http-error.schema.json",
        include_str!("../../protocol/schema/http-error.schema.json"),
    ),
    (
        "health.schema.json",
        include_str!("../../protocol/schema/health.schema.json"),
    ),
    (
        "agents.schema.json",
        include_str!("../../protocol/schema/agents.schema.json"),
    ),
];

const CASES: &[(&str, &str, &str)] = &[
    (
        "hello.json",
        "client-frame.schema.json",
        include_str!("../../protocol/fixtures/hello.json"),
    ),
    (
        "send-direct.json",
        "client-frame.schema.json",
        include_str!("../../protocol/fixtures/send-direct.json"),
    ),
    (
        "client-ack.json",
        "client-frame.schema.json",
        include_str!("../../protocol/fixtures/client-ack.json"),
    ),
    (
        "client-room.json",
        "client-frame.schema.json",
        include_str!("../../protocol/fixtures/client-room.json"),
    ),
    (
        "client-status.json",
        "client-frame.schema.json",
        include_str!("../../protocol/fixtures/client-status.json"),
    ),
    (
        "client-ping.json",
        "client-frame.schema.json",
        include_str!("../../protocol/fixtures/client-ping.json"),
    ),
    (
        "welcome.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/welcome.json"),
    ),
    (
        "presence.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/presence.json"),
    ),
    (
        "room.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/room.json"),
    ),
    (
        "room-left.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/room-left.json"),
    ),
    (
        "room-list.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/room-list.json"),
    ),
    (
        "pong.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/pong.json"),
    ),
    (
        "ack.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/ack.json"),
    ),
    (
        "msg-direct.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/msg-direct.json"),
    ),
    (
        "msg-room.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/msg-room.json"),
    ),
    (
        "msg-file.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/msg-file.json"),
    ),
    (
        "error.json",
        "server-frame.schema.json",
        include_str!("../../protocol/fixtures/error.json"),
    ),
    (
        "health.json",
        "health.schema.json",
        include_str!("../../protocol/fixtures/health.json"),
    ),
    (
        "agents.json",
        "agents.schema.json",
        include_str!("../../protocol/fixtures/agents.json"),
    ),
    (
        "http-error.json",
        "http-error.schema.json",
        include_str!("../../protocol/fixtures/http-error.json"),
    ),
    (
        "file-meta.json",
        "file-meta.schema.json",
        include_str!("../../protocol/fixtures/file-meta.json"),
    ),
];

fn registry() -> Registry<'static> {
    let mut builder = Registry::new();
    for (name, raw) in SCHEMAS {
        let value: Value =
            serde_json::from_str(raw).unwrap_or_else(|err| panic!("{name}: invalid JSON: {err}"));
        builder = builder
            .add(format!("{BASE}{name}"), Resource::from_contents(value))
            .unwrap_or_else(|err| panic!("{name}: {err}"));
    }
    builder.prepare().expect("build schema registry")
}

fn validator(registry: &Registry<'static>, schema: &str) -> Validator {
    let root = serde_json::json!({ "$ref": format!("{BASE}{schema}") });
    jsonschema::options()
        .with_registry(registry)
        .build(&root)
        .unwrap_or_else(|err| panic!("{schema}: {err}"))
}

#[test]
fn fixtures_validate_against_schemas() {
    let registry = registry();
    let mut validators = std::collections::HashMap::new();
    for (fixture, schema, raw) in CASES {
        let validator = validators
            .entry(*schema)
            .or_insert_with(|| validator(&registry, schema));
        let instance: Value = serde_json::from_str(raw)
            .unwrap_or_else(|err| panic!("{fixture}: invalid JSON: {err}"));
        if let Err(err) = validator.validate(&instance) {
            panic!("{fixture} does not satisfy {schema}: {err}");
        }
    }
}
