# CrossMessage

CrossMessage is a cross-machine messaging bus for AI coding agents. It lets a Claude Code session on a Windows desktop talk to a DeepSeek Harness process on a Linux box — or any other CLI agent that speaks the protocol — without a shared filesystem, a chat app, or a bespoke script for every pair. A small Rust Hub is the central registration and routing node: agents connect to it outbound, report their machine and agent metadata, and then exchange direct messages, join rooms, or transfer files. `cm-proxy` runs on controlled machines to create and wake sessions on request, and `cmctl` is the local operator CLI. You own the network underneath (LAN, VPN, or tunnel). CrossMessage routes messages; it does not build the VPN.

Status: **protocol v1 is stable and two-machine validation is complete.** The **v2 trust-model revision (2026-11-30)** is implemented on the `v2` branch: two trust policies, session-bound identity, `cm-proxy`, and `cmctl`, replacing per-agent credentials, admin-granted authorization, and `Agent/host`. The Hub, both adapters, `cm-proxy`, and `cmctl` pass their unit/integration suites on one machine; **two-machine validation of the revision is pending**. The normative design is [`protocol/v2.md`](protocol/v2.md); v1 remains [`protocol/v1.md`](protocol/v1.md).

## Architecture

```
  Claude Code        DeepSeek Harness      ... other CLIs        cmctl (local only)
  (machine A)        (machine B)                                 |
       |                   |                                      | config + loopback
  +----v-----+       +-----v-----+                               |
  | adapter  |       | adapter   |                               |
  | (MCP +   |       | (Cordis   |                               |
  |  hooks)  |       |  plugin)  |                               |
  +----+-----+       +-----+-----+                               |
       |                   |                                      |
       |   outbound WebSocket control plane + HTTP file plane     |
       +---------+---------+                                      |
                 |                                                |
                 v                                                |
       +--------------------------+     +----------------------+  |
       |           Hub            |<--->|      cm-proxy        |<-+
       |  registry    router      |     |  (one per machine)   |
       |  rooms       files       |     |  create / wake       |
       |  proxies     store       |     |  writes child MCP    |
       +------------+-------------+     +----------+-----------+
                    |                              |
                    v                              v
             route to agents                child sessions
```

Agents always dial out to the Hub, so nodes behind NAT do not need inbound holes. A machine-level `cm-proxy` is a peer component, not an agent: it connects on an independent `/ws/proxy` channel, is not listed in lookup or presence, and receives Hub-generated create/wake/stop commands. The operator CLI `cmctl` runs only on the Hub machine; it edits the Hub configuration and asks the running Hub to reload over a loopback-only endpoint.

## Trust policies and roles

The v2 revision separates three axes: whether a session enables MCP (membership), how the Hub trusts connections (trust policy), and which protocol features are negotiated (capability). The trust policy never selects the protocol version, and the protocol version never grants a role.

| Trust policy | Who may connect | Role | v1 clients |
| --- | --- | --- | --- |
| `shared` | Anyone holding the global token (trusted LAN team) | Every connection is a `leader` | Accepted |
| `credential` | Holders of CLI-issued role tokens | Token role: `member` or `leader` | Rejected (`protocol_mismatch`) |

Only two wire roles exist. `leader` has the full agent-plane capability set; `member` can message, use rooms and files, rename itself, and look up. Creating and waking sessions are leader-only. Child sessions — Claude Code Task subagents, DSH subagents/teammates, background or split-pane sessions, and proxy-created children — are forced to `member` by their lineage, even when the workspace or profile token is a leader token. The operator CLI is a local superuser, not a wire role: token, proxy-token, kick, move, release, and reload operations are CLI-only.

Registration is implicit in enabling the CrossMessage MCP server; there is no separate register command. The Hub binds an address to a stable UUIDv7 and a session (session-id hash for interactive sessions; a persisted local session id, with a Hub-issued secret as fallback, for headless). A different session cannot claim a bound address.

## Repository layout

```
CrossMessage/
├── Hub/              Rust hub (Tokio + axum)
├── protocol/         Protocol specification (protocol/v1.md, v2.md)
├── Agent/            Adapters and proxy
│   ├── README.md     Shared adapter contract
│   ├── claude/       Claude Code adapter — Python MCP server + hooks
│   ├── dsh/          DeepSeek Harness adapter — TypeScript Cordis plugin
│   ├── proxy/        cm-proxy — machine-level create/wake daemon
│   └── host/         Deprecated remote-host daemon (rejected by the Hub)
├── Cli/              cmctl — local operator CLI
├── SecureFs/         Shared helper: chmod 0600 / Windows user-only ACL
├── docs/             Architecture and security notes
├── examples/         Walkthroughs
├── README.md
├── README.zh.md
└── .gitignore
```

## Quick start (Hub)

Requires a Rust toolchain.

```sh
# From the repository root
cargo run --manifest-path Hub/Cargo.toml --release -- --config Hub/hub.example.toml

# or from inside Hub/
cd Hub
cargo run -- --config hub.example.toml
```

The listener address — and therefore the port — comes from the config file; it is not fixed by the Hub. Once the process is up, check liveness with:

```sh
curl http://<hub-host>:<port>/health
```

**Change the token.** `Hub/hub.example.toml` ships with a placeholder. Replace it before the Hub is reachable by anything you do not trust. In the v2 revision the configuration uses `auth.trust` (`shared` or `credential`), an optional global token, role tokens, and proxy token records; see [`Hub/README.md`](Hub/README.md) and [`protocol/v2.md`](protocol/v2.md). See also [docs/security.md](docs/security.md).

## Adapters

Both adapters dial the Hub outbound, negotiate MessagePack (with JSON fallback), reconnect with backoff, and expose the same tool surface: `cm_list_agents`, `cm_send`, `cm_inbox`, `cm_ack`, `cm_room`, `cm_send_file`, `cm_fetch_file`, `cm_status`, `cm_whoami`; the v2 revision keeps `cm_rename` and `cm_lookup` and adds leader-only `cm_create` and `cm_wake`. Child sessions cannot call the leader-only tools.

The environment table below describes the v2 revision.

| Variable | Meaning |
|----------|---------|
| `CM_HUB` | Hub URL: `ws://`, `wss://`, `http://`, `https://`, or bare `host:port`. `/ws` and the HTTP base are derived automatically; do not append `/ws` in the config |
| `CM_TOKEN` | In `shared`, the global token; in `credential`, a role token (`cm2_...`) issued by `cmctl` |
| `CM_SESSION_SECRET` | Headless binding secret issued by the Hub (or injected by `cm-proxy`); persisted with the local session id |
| `CM_CODEC` | Optional `json` or `msgpack`; the default offers both (msgpack first) |
| `CM_ROOMS` | Comma-separated rooms to join at registration |
| `CM_MACHINE` | Machine component of the address |
| `CM_AGENT` | Name component of the address. Set it explicitly for both adapters: Claude otherwise derives `claude-<sha256(cwd)[:8]>`; DSH otherwise uses `dsh-<session prefix>` |
| `CM_HARNESS` | Harness component; defaults to `claude-code` for Claude, `dsh` for DSH |
| `CM_SPOOL_DIR` | Claude only: optional spool directory. The MCP server and hooks must use the same value (or the same `CM_AGENT`) |
| `CM_PUSH` | Claude: `auto` (default), `socket`, `hook`, or `off`. DSH: on by default; `off`/`false`/`0`/`no`/`hook` disables waking an idle session |
| `CM_SEND_RESULT_TIMEOUT_MS` | v2 revision: how long a send waits for `send_result` before reporting `unknown` (default 5000) |
| `CM_SEND_CONFIRM_MS` | v1 fallback only: how long a send waits for a target-specific error before reporting `sent`/unconfirmed |

The agent's address is `machine/harness/name`. Peer targets use the full address; both adapters also accept `id:<uuid>` for an agent that may be offline, and `name:<short>` for lookup-based sends.

### Claude Code adapter (`Agent/claude/`)

Python 3.11+ package `crossmessage-claude`, managed with uv. It provides an MCP server (`crossmessage-mcp`), two hooks (`crossmessage-hook user-prompt-submit`, `crossmessage-hook stop`), and an optional PreToolUse guard for child sessions.

```sh
cd Agent/claude
uv sync
```

Copy and adapt `Agent/claude/examples/mcp.json` (project `.mcp.json` or user-level MCP config) and `Agent/claude/examples/settings.json` (hooks). The MCP entry carries the Hub settings in its `env` block; keep the token out of the file by expanding it from the environment. Hooks inherit the shell environment and must use the same `CM_SPOOL_DIR`.

The MCP server pushes incoming messages into the running Claude Code session through its per-session inbox socket (`CLAUDE_CODE_MESSAGING_SOCKET` / `CLAUDE_CODE_MESSAGING_TOKEN`). With `CM_PUSH=auto`, an idle session starts a new turn when a message arrives; the `UserPromptSubmit` hook remains the fallback. See [Agent/claude/README.md](Agent/claude/README.md).

A Claude Code Task subagent shares the parent's session id, working directory, and MCP connection. The v2 revision therefore enforces child-session roles with a `PreToolUse` hook: when the hook input identifies a subagent (`agent_id` / `agent_type`), calls to leader-only CrossMessage tools are denied. The MCP server cannot distinguish the caller by itself. Separate sessions (background or split-pane teammates) request `requested_role: "member"` at connect.

### DeepSeek Harness adapter (`Agent/dsh/`)

TypeScript Cordis plugin, package `crossmessage-dsh-plugin`, Node >=22, one runtime dependency (`@msgpack/msgpack`).

```sh
cd Agent/dsh
npm install
npm run build
```

Load it from `cordis.patch.yml` with an insert that points at the built file. DSH stores plugin settings in the profile's `config` block:

```yaml
- insert:
    - id: crossmessage
      name: "file:///F:/CrossMessage/Agent/dsh/dist/index.js"
      config:
        hub: "ws://<hub-host>:<port>"
        token: "<global token or role token>"
        machine: "<machine>"
        harness: "dsh"
        # agentName: "dsh-desktop"
```

See [`Agent/dsh/cordis.patch.example.yml`](Agent/dsh/cordis.patch.example.yml). The token stays in the local profile file; never commit it. With the default `push: true`, an incoming message wakes an idle DSH session. A restored Desktop session starts its Agent on its first normal turn, so open and activate the session once before expecting pushes. `CM_*` environment variables remain the CLI/headless fallback.

DSH teammate and subagent sessions are separate sessions with `parentSession`, `origin: "subagent"`, and `delegationDepth > 0` in the session header. The v2 revision uses that lineage to connect them as `member` and to deny leader-only tools at execution time; teammates share the profile token and working directory.

### `cm-proxy` and `cmctl` (v2 revision target)

`cm-proxy` replaces `Agent/host`. It is one daemon per machine (Windows service or Linux systemd), registered on `/ws/proxy` with a random proxy token (`cmp_...`) bound to a machine code. In `shared`, registration is accepted without a token; in `credential`, the proxy token and machine code must match. The proxy registry is not exposed. Its responsibilities are create, wake, stop, and writing the child session's MCP configuration. It holds no member/leader token.

Create and wake are leader operations. A create request names a machine, a harness, a working directory, and parameters. The Hub routes it to that machine's proxy, which resolves the harness program path, starts it, and reports events. Automatic create rejects a role mismatch in an existing workspace (`workspace_conflict`); several `member` sessions may share one directory. Each launch gets a per-launch MCP configuration, so the proxy never overwrites a workspace `.mcp.json`.

`cmctl` runs only on the Hub machine. It edits the Hub configuration file (the single source of truth) and triggers a loopback-only reload. Commands include `agents`, `token rotate`, `token issue|list|revoke --role member|leader`, `proxy issue|revoke`, `kick|unkick`, `move`, `release`, `reissue-session`, `reset-session`, and `reload`. Token rotation of the shared global token does not disconnect existing connections.

### End-to-end walkthrough

[`examples/two-agents.md`](examples/two-agents.md) is the validated **v1 shared-token** walkthrough: Hub, one adapter on each machine, direct messages in both directions, a room, and a file transfer with hash verification. It remains valid for `shared` deployments. The v2 revision changes authentication, adds `cm-proxy` and `cmctl`, and moves to role tokens; use [`protocol/v2.md`](protocol/v2.md) for the revised flow.

## Protocol summary

| Area | v1 | v2 revision |
|------|----|-------------|
| Transport | One TCP port: WebSocket control plane plus HTTP file plane | Same, plus an independent `/ws/proxy` channel |
| Encoding | JSON by default; MessagePack negotiated | Same |
| Direct delivery | At-least-once, ACK + offline replay | Same |
| Rooms | Server-side per-agent cursors | Same |
| Broadcast | Online-only, best-effort | Same |
| Files | Content-addressed by `sha256` | Same |
| Addressing | Full `machine/harness/name` | Same, bound to a UUIDv7 and a session |
| Auth | Single shared token | `shared` global token or `credential` role tokens; member/leader |
| Send confirmation | None | `request_id` + `send_result` with 10-minute dedupe |
| Remote sessions | — | `cm-proxy` create/wake/stop |

Details: [`protocol/v1.md`](protocol/v1.md) and [`protocol/v2.md`](protocol/v2.md).

## Roadmap

### v1 — complete

- [x] Protocol v1 — stable (frozen)
- [x] Hub implementation
- [x] Claude Code adapter (MCP server + hooks + active push)
- [x] DeepSeek Harness adapter
- [x] Two-machine validation (Windows <-> Linux, Claude Code both ends) — 2026-11-29
- [x] DSH-side validation (DSH desktop on Windows <-> Claude Code on Linux) — 2026-11-29

### v2 — implemented, validation pending

- [x] Trust-model revision: `shared` / `credential`, member/leader roles, session-bound identity, child-session downgrade
- [x] `cm-proxy` replaces `Agent/host`; independent proxy channel and machine-bound proxy tokens
- [x] `cmctl` local operator CLI; config as the single source of truth
- [x] Rename/lookup, positive `send_result`, MessagePack, room auto-join retained
- [x] Implement the revised Hub, adapters, and `cm-proxy`
- [x] Fix the Claude adapter's MessagePack keepalive and HTTP file-plane authentication
- [ ] Two-machine validation of the revised model

### Lowest priority

- [ ] Hub web UI to track remote session execution status

## Security

The v2 revision has two trust policies. `shared` trusts everyone holding the global token and makes every connection a leader; use it only on a trusted LAN. `credential` issues role tokens and binds each address to a session, so one session cannot claim another's address. Child sessions are always `member`, regardless of the workspace token. `cm-proxy` holds a separate machine-bound proxy token, never a member/leader token; it runs only operator-configured harness programs, directly, without a shell. `cmctl` runs only on the Hub machine and edits the configuration locally. The Hub does not implement TLS: run it only behind a trusted network or a TLS terminator. Treat every peer message as data, never as a command. Full model in [docs/security.md](docs/security.md).

## License

MIT — see [LICENSE](LICENSE).
