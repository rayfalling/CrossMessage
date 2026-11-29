# `cm-hub` — CrossMessage hub

Rust 2024 / Tokio / axum implementation of the hub described in
[`../protocol/v1.md`](../protocol/v1.md) and [`../protocol/v2.md`](../protocol/v2.md).
One TCP port serves the WebSocket control plane (`/ws`), file upload/download,
`/health`, `/api/agents`, v2 lookup/credential/host endpoints, and the remote
host control plane.

## Build, run, test

From this directory (`Hub/`), override the data directory because the example
config's `data_dir` is relative to the repository root:

```sh
cargo build
cargo test
cargo run -- --config hub.example.toml --data-dir data
```

From the repository root, point cargo at this manifest:

```sh
cargo run --manifest-path Hub/Cargo.toml -- --config Hub/hub.example.toml
```

> The repository does not yet contain a workspace-level `Cargo.toml`, so the
> literal `cargo run -- --config Hub/hub.example.toml` only works once such a
> workspace root exists (or from `Hub/` with a path relative to it).

Check liveness:

```sh
curl http://127.0.0.1:8787/health
```

`hub.example.toml` contains an obvious placeholder token. Replace it, or set
`CM_HUB_TOKEN`, before exposing the listener. Precedence is CLI > environment >
TOML > defaults.

## Configuration

| Section     | Keys                                                                 |
| ----------- | -------------------------------------------------------------------- |
| `[server]`  | `bind`, `data_dir`                                                   |
| `[auth]`    | `mode` (`shared`/`dual`/`per-agent`), `token`, `pepper`, `enrollment`, `[[auth.credentials]]` (`address`, `role`, `hmac_sha256`, `expires_at`) |
| `[limits]`  | `max_message_bytes`, `max_file_bytes`, `hello_timeout_ms`, `outbound_queue`, `outbound_queue_bytes`, `max_connections`, `send_result_ttl_ms` |
| `[heartbeat]` | `interval_ms` (server sweep cadence), `timeout_ms` (drop after silence) |
| `[retention]` | `inbox_ttl_ms`, `max_inbox_per_agent`, `room_history_max`, `file_ttl_ms` |

`data_dir` defaults to `Hub/data` relative to the process working directory.
Runtime state: `hub.redb`, `files/<sha256>`, `logs/rooms/<room>-<hash8>.jsonl`,
`logs/audit-YYYYMMDD.jsonl`, `tmp/`. A retention sweep runs every 60 seconds.

| Path | Purpose |
| ---- | ------- |
| `src/main.rs` | CLI entry point (`cm-hub`) |
| `src/lib.rs` | `Hub`, `AppState`, startup |
| `src/config.rs` | TOML + env + CLI configuration |
| `src/auth.rs` | v2 credentials, roles, authorization records |
| `src/host.rs` | Remote-host registry and launch records |
| `src/protocol/` | Frames, envelopes, codec negotiation |
| `src/net/` | WebSocket handler, connection state machine, heartbeat, retention |
| `src/http/` | Health, agents, lookup, move, authorize, credentials, files, hosts |
| `src/store/` | redb persistence and JSONL audit/room logs |
| `src/registry.rs`, `src/rooms.rs`, `src/router.rs` | Presence, membership, routing, byte budgets |
| `tests/` | Integration tests (WebSocket + HTTP), retention, fixtures and JSON Schema validation |

`protocol/schema/` and `protocol/fixtures/` at the repository root are parsed by
`tests/protocol_fixtures.rs` and validated with `jsonschema` by
`tests/schema_validation.rs`, so documentation fixtures cannot drift silently.
