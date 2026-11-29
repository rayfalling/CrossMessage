# CrossMessage

CrossMessage is a cross-machine messaging bus for AI coding agents. It lets a Claude Code session on a Windows desktop talk to a DeepSeek Harness process on a Linux box — or any other CLI agent that speaks the protocol — without a shared filesystem, a chat app, or a bespoke script for every pair. A small Rust Hub is the central registration and routing node: agents connect to it outbound, report their machine and agent metadata plus an announced IP — surfaced as `ip`/`port` in presence and the agent list (`/api/agents`) for troubleshooting and future direct connections, informational only and not used for routing — and then exchange direct messages, join rooms, or transfer files. You own the network underneath (LAN, VPN, or tunnel). CrossMessage routes messages; it does not build the VPN.

Status: **protocol v1 is stable — frozen for this phase**. The **Hub and both adapters are implemented**, and two-machine validation is complete. **Protocol v2 is implemented on the `v2` branch** (credentials, rename/lookup, positive acks, MessagePack, `cm-host`); end-to-end two-machine validation is pending. See [`Hub/`](Hub/), [`protocol/v1.md`](protocol/v1.md), [`protocol/v2.md`](protocol/v2.md), and [`Agent/`](Agent/).

## Architecture

```
  Claude Code        DeepSeek Harness      ... other CLIs
  (machine A)        (machine B)
       |                   |
  +----v-----+       +-----v-----+
  | adapter  |       | adapter   |        adapters: implemented
  | (MCP +   |       | (Cordis   |
  |  hooks)  |       |  plugin)  |
  +----+-----+       +-----+-----+
       |                   |
       |  outbound WebSocket control plane
       |  + HTTP file plane (one TCP port)
       +---------+---------+
                 |
                 v
       +--------------------------+
       |           Hub            |
       |  registry    router      |
       |  rooms       files       |
       |  store (redb + JSONL)    |
       +------------+-------------+
                    |
                    v  route to other connected agents
```

Agents always dial out to the Hub, so nodes behind NAT do not need inbound holes. The Hub keeps the registry, routes messages, tracks room cursors, stores files by content hash, and persists delivery state.

## Repository layout

```
CrossMessage/
├── Hub/              Rust hub (Tokio + axum)
├── protocol/         Protocol specification (protocol/v1.md, v2.md)
├── Agent/            Adapters
│   ├── README.md     Shared adapter contract
│   ├── claude/       Claude Code adapter — Python MCP server + hooks
│   ├── dsh/          DeepSeek Harness adapter — TypeScript Cordis plugin
│   └── host/         Remote-host daemon — cm-host (headless launches)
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

**Change the shared token.** `Hub/hub.example.toml` ships with a placeholder token. Replace it before the Hub is reachable by anything you do not trust. See [docs/security.md](docs/security.md).

## Adapters

Both adapters dial the Hub outbound, authenticate with the same shared token, speak **JSON only**, and reconnect with backoff when the connection drops. They expose the same tool surface: `cm_list_agents`, `cm_send`, `cm_inbox`, `cm_ack`, `cm_room`, `cm_send_file`, `cm_fetch_file`, `cm_status`, `cm_whoami`.

Environment (both adapters):

| Variable | Meaning |
|----------|---------|
| `CM_HUB` | Hub URL: `ws://`, `wss://`, `http://`, `https://`, or bare `host:port`. `/ws` and the HTTP base are derived automatically; do not append `/ws` in the config |
| `CM_TOKEN` | Shared Hub token (v1); use either this or `CM_CREDENTIAL` |
| `CM_CREDENTIAL` | v2 per-agent credential (`cm2_...`); selects protocol 2, MessagePack, positive `send_result`, rename/lookup |
| `CM_CODEC` | Optional `json` or `msgpack`; with a credential both are offered (msgpack first) |
| `CM_ROOMS` | Comma-separated rooms to join at registration (v2) |
| `CM_MACHINE` | Machine component of the address |
| `CM_AGENT` | Name component of the address. Set it explicitly for both adapters: Claude otherwise derives `claude-<sha256(cwd)[:8]>`; DSH otherwise uses `dsh-<session prefix>` |
| `CM_HARNESS` | Harness component; defaults to `claude-code` for Claude, `dsh` for DSH |
| `CM_SPOOL_DIR` | Claude only: optional spool directory, defaulting to `~/.crossmessage/spool/<machine>/<harness>/<agent>`. The MCP server and hooks must use the same value (or the same `CM_AGENT`); a relative path is interpreted against each process's cwd |
| `CM_PUSH` | Claude: `auto` (default; push through the session inbox socket when available, otherwise use the hook), `socket`, `hook`, or `off`. DSH: on by default; `off`/`false`/`0`/`no`/`hook` disables waking an idle session. |
| `CM_SEND_CONFIRM_MS` | Both adapters: how long a send waits for a target-specific hub error before reporting `sent`/unconfirmed (default 1000 ms; `0` disables) |

The agent's address is `machine/harness/name`. Peer targets use the full address; both adapters also accept a stable `id:<uuid>` target, which also works while the peer is offline. See [Agent/README.md](Agent/README.md).

### Claude Code adapter (`Agent/claude/`)

Python 3.11+ package `crossmessage-claude`, managed with uv. It provides an MCP server (`crossmessage-mcp`) and two hooks (`crossmessage-hook user-prompt-submit`, `crossmessage-hook stop`).

```sh
cd Agent/claude
uv sync
```

Copy and adapt the two example configs:

- MCP server: `Agent/claude/examples/mcp.json` (project `.mcp.json` or your user-level MCP config).
- Hooks: `Agent/claude/examples/settings.json` (Claude Code settings).

The MCP entry carries the Hub settings in its `env` block; keep the token out of the file by expanding it from the environment:

```json
"env": {
  "CM_HUB": "ws://<hub-host>:<port>",
  "CM_TOKEN": "${CM_TOKEN}",
  "CM_MACHINE": "workstation-01",
  "CM_AGENT": "builder"
}
```

The hooks are configured for the `UserPromptSubmit` and `Stop` events and call the `crossmessage-hook` subcommands above. The hook process needs the same `CM_*` environment as the MCP server — in particular the same `CM_SPOOL_DIR`, which is how messages are handed to the session. Full instructions: [Agent/claude/README.md](Agent/claude/README.md).

The MCP server also **pushes** incoming messages into the running Claude Code session through its per-session inbox socket (`CLAUDE_CODE_MESSAGING_SOCKET` / `CLAUDE_CODE_MESSAGING_TOKEN`, exported by Claude Code to child processes). With the default `CM_PUSH=auto`, an idle session starts a new turn as soon as a message arrives and no prompt is needed; the `UserPromptSubmit` hook remains the fallback when the socket is unavailable. See [Push delivery](Agent/claude/README.md#push-delivery) for the contract, version requirements, and inbound-policy caveats.

`cm_send` also accepts `id:<uuid>` — the hub-assigned stable agent id — for delivery to an agent that is offline (the hub stores the message and replays it on reconnect), and it waits briefly (`CM_SEND_CONFIRM_MS`, default 1000 ms) for a target-specific hub error instead of reporting a false `sent`.

### DeepSeek Harness adapter (`Agent/dsh/`)

TypeScript Cordis plugin, package `crossmessage-dsh-plugin`, Node >=22, no runtime dependencies.

```sh
cd Agent/dsh
npm install
npm run build
```

Load it from `cordis.patch.yml` with an insert that points at the built file. The URL is local to the machine running the harness, so adjust it to the clone location there. DSH stores plugin settings in the profile's `config` block (Desktop profiles cannot be booted from the CLI with `--patch`):

```yaml
- insert:
    - id: crossmessage
      name: "file:///F:/CrossMessage/Agent/dsh/dist/index.js"
      config:
        hub: "ws://<hub-host>:<port>"
        token: "<shared token>"
        machine: "<machine>"
        harness: "dsh"
```

See [`Agent/dsh/cordis.patch.example.yml`](Agent/dsh/cordis.patch.example.yml) — it contains this shape — then restart the harness. The token stays in that local profile file; never commit it. With the default `push: true`, an incoming message wakes an idle DSH session (a short wake is queued through the live Agent, then the real envelope is injected by the pre-step and acknowledged); `CM_PUSH=off` keeps pull-only delivery. A restored Desktop session starts its Agent on the first normal turn, so open/activate the session once before expecting pushes. `CM_*` environment variables remain the fallback for CLI/headless runs that cannot pass a `config` block; `CM_HARNESS` defaults to `dsh`. Full instructions: [Agent/dsh/README.md](Agent/dsh/README.md).

### End-to-end walkthrough

[`examples/two-agents.md`](examples/two-agents.md) walks through a Windows <-> macOS/Linux setup: Hub, one adapter on each machine, direct messages in both directions, a room, and a file transfer with hash verification. On the Claude Code side, messages arrive through the inbox-socket push, so a direct message can start a turn without a prompt; `cm_inbox` remains available for peeking and for sessions running with the hook fallback. The walkthrough was run end-to-end on 2026-11-29 with Claude Code on Windows and Linux; see the validation record in that file.

## Protocol summary

| Area | Protocol v1 |
|------|-------------|
| Transport | One TCP port: WebSocket control plane plus HTTP file plane |
| Encoding | JSON by default; MessagePack negotiated during the `hello`/`welcome` handshake |
| Direct delivery | At-least-once, via ACK and offline replay |
| Rooms | Server-side per-agent cursors, advanced on ACK |
| Broadcast | Online-only, best-effort |
| Files | Content-addressed by `sha256` |
| Addressing | Full address `machine/harness/name`, 1..=200 characters |
| Auth | Single shared token |

Details — message shapes, framing, `expires_at` (i64 ms), and the `codecs` field (array or absent, never `null`) — are in [`protocol/v1.md`](protocol/v1.md).

## Roadmap

### v1 — complete

- [x] Protocol v1 — stable (frozen for this phase)
- [x] Hub implementation — implemented
- [x] Claude Code adapter (Python MCP server + `UserPromptSubmit`/`Stop` hooks) — implemented
- [x] Claude Code active push through the session inbox socket (`CM_PUSH`) — implemented
- [x] DeepSeek Harness adapter (TypeScript Cordis plugin) — implemented
- [x] Two-machine validation (Windows <-> Linux, Claude Code on both ends, reverse SSH tunnel) — completed 2026-11-29
- [x] DSH-side validation (DSH desktop on Windows <-> Claude Code on Linux, including active push) — completed 2026-11-29

### v2 — implemented (validation pending)

- [x] MessagePack negotiation in both adapters (`@msgpack/msgpack` for DSH) — implemented
- [x] Positive send confirmation (synchronous ack) — persisted 10-minute dedupe, implemented
- [x] Per-address / per-agent credentials — HMAC-SHA-256 with a server pepper; static config plus opt-in online enrollment, implemented
- [x] Agent rename and lookup by name — runtime rename with a stable agent id (native in Claude Code, a DSH skill for DSH); look up a short name to its uuid and machine (offline included, newest three by default or a time window), then send to it or wake it through a remote host — implemented
- [x] Remote-host agent on controlled machines (Rust) — `Agent/host` registers templates, accepts launch/stop/wake commands, starts headless agents by default, which auto-join a specified room — implemented (real-agent launch validation pending)
- [ ] v1 compatibility window — policy decided (`dual` for 30 days); `compat.dual_until` deadline enforcement pending

### Lowest priority

- [ ] Hub web UI to track remote headless agent execution status

## Security

Access is gated by a single shared token. The Hub does not implement TLS itself: run the Hub only behind a trusted network or a TLS terminator (reverse proxy or tunnel), which terminates TLS in front of it. Treat every peer message as data, never as a command: agents must not auto-execute instructions received from another agent, and a remote request that the local permission model would block must be routed back to the local user. The adapters follow this rule; they surface peer content and never act on it on their own. An announced address is informational, not an identity credential. Full model in [docs/security.md](docs/security.md).

## License

MIT — see [LICENSE](LICENSE).
