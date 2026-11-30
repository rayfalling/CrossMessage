# `cm-hub` — CrossMessage hub

Rust 2024 / Tokio / axum implementation of the hub described in
[`../protocol/v1.md`](../protocol/v1.md) and the revised
[`../protocol/v2.md`](../protocol/v2.md).

Status: the Hub implements the **2026-11-30 trust-model revision**: two trust
policies (`shared` / `credential`), member/leader roles, session-bound identity,
`cm-proxy`, and the loopback operator endpoints. Unit and single-machine
integration tests pass; two-machine validation is pending. Legacy `Agent/host`
registration is rejected.

One TCP port serves the WebSocket control plane (`/ws`), the proxy control
channel (`/ws/proxy`), file upload/download, `/health`, `/api/agents`,
`/api/lookup`, create/stop/wake endpoints, and loopback-only `/_admin/*`
operator endpoints.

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

Check liveness:

```sh
curl http://127.0.0.1:8787/health
```

`hub.example.toml` contains an obvious placeholder token. Replace it, or set
`CM_HUB_TOKEN`, before exposing the listener. Precedence is CLI > environment >
TOML > defaults.

## Configuration (v2 revision target)

| Section | Keys |
| ------- | ---- |
| `[server]` | `bind`, `data_dir`, `state_dir` (launch records and `admin.secret`; defaults to `config` next to the executable) |
| `[auth]` | `trust` (`shared` / `credential`), `pepper`, `token` (shared global token) |
| `[[auth.tokens]]` | `id`, `role` (`member` / `leader`), `hmac_sha256`, `revoked` — credential mode only |
| `[[auth.proxies]]` | `id`, `machine`, `machine_code`, `hmac_sha256`, `revoked` — credential mode only |
| `[limits]` | `max_message_bytes`, `max_file_bytes`, `hello_timeout_ms`, `outbound_queue`, `outbound_queue_bytes`, `max_connections`, `send_result_ttl_ms`, `create_rate_limit_ms` |
| `[heartbeat]` | `interval_ms`, `timeout_ms` |
| `[retention]` | `inbox_ttl_ms`, `max_inbox_per_agent`, `room_history_max`, `file_ttl_ms` |

There is no `enrollment`, no `dual` mode, and no credential `expires_at`.
Tokens and proxy tokens are issued and revoked by `cmctl`; the config file is
the single source of truth.

`data_dir` defaults to `Hub/data` relative to the process working directory.
Runtime state in `data_dir`: `hub.redb`, `files/<sha256>`, `logs/rooms/<room>-<hash8>.jsonl`,
`logs/audit-YYYYMMDD.jsonl`, `tmp/`. In `state_dir`: `admin.secret` (loopback
operator secret) and `launches.json` (persisted proxy launches); both are
restricted to the current user. A retention sweep runs every 60 seconds.

## HTTP and WebSocket surface (v2 revision target)

| Path | Auth | Purpose |
| ---- | ---- | ------- |
| `/health` | none | Liveness and counters |
| `/ws` | global token or role token | Agent control plane |
| `/ws/proxy` | proxy token (or none in `shared`) | `cm-proxy` control channel |
| `/api/agents` | any member/leader | Online/bound agent snapshot |
| `/api/lookup` | any member/leader | Lookup by short name |
| `/api/create` | leader | Create a session through a machine's proxy |
| `/api/launches/{id}/stop` | leader | Stop a created session |
| `/api/agents/{id}/wake` | leader | Resume an offline wakeable session |
| `/files` | any member/leader | Upload |
| `/files/{file_id}` | any member/leader | Download by sha256 |
| `/_admin/*` | loopback + local admin secret | reload, list, kick/unkick, release, reset/reissue-session, move |

Removed relative to the 2026-11-29 draft: `/api/authorize*`, `/api/enroll`,
`/api/credentials/*`, `/api/hosts/*`, and every admin-credential path.

## Module map

| Path | Purpose |
| ---- | ------- |
| `src/main.rs` | CLI entry point (`cm-hub`) |
| `src/lib.rs` | `Hub`, `AppState`, startup |
| `src/config.rs` | TOML + env + CLI configuration |
| `src/auth.rs` | Trust policies, role tokens, proxy tokens, session binding |
| `src/net/` | WebSocket handler, handshake, heartbeat, retention, `/ws/proxy` |
| `src/http/` | Health, agents, lookup, create/stop/wake, loopback operator |
| `src/store/` | redb persistence and JSONL audit/room logs |
| `src/registry.rs`, `src/rooms.rs`, `src/router.rs` | Presence, membership, routing |
| `src/proxy.rs` | Proxy registry, harness routing, persisted launch records |
| `tests/` | Integration tests, retention, fixtures, schema validation |

`protocol/schema/` and `protocol/fixtures/` are parsed by
`tests/protocol_fixtures.rs` and validated with `jsonschema` by
`tests/schema_validation.rs`; v1 fixtures stay authoritative until the v2
revision's schemas land.

## Security notes

- `shared` is a trusted-LAN policy: every connection is a leader and can speak
  as any address. `credential` uses role tokens; an address is bound to a
  session and cannot be claimed by another session.
- Child sessions are members by lineage, even with a leader token.
- `cm-proxy` holds only a machine-bound proxy token; it never holds a
  member/leader token and never interprets a peer message as a command.
- `cmctl` is local-only; the configuration file is the source of truth and the
  loopback admin endpoints require `admin.secret`.
- The Hub does not implement TLS.
