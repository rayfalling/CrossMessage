# CrossMessage

CrossMessage is a cross-machine messaging bus for AI coding agents. It lets a Claude Code session on a Windows desktop talk to a DeepSeek Harness process on a Linux box — or any other CLI agent that speaks the protocol — without a shared filesystem, a chat app, or a bespoke script for every pair. A small Rust Hub is the central registration and routing node: agents connect to it outbound, report their machine and agent metadata plus an announced IP — surfaced as `ip`/`port` in presence and the agent list (`/api/agents`) for troubleshooting and future direct connections, informational only and not used for routing — and then exchange direct messages, join rooms, or transfer files. You own the network underneath (LAN, VPN, or tunnel). CrossMessage routes messages; it does not build the VPN.

Status: **protocol v1 is stable — frozen for this phase** — while the **Hub implementation is still in progress**. See [`Hub/`](Hub/) and [`protocol/v1.md`](protocol/v1.md). The protocol text is settled; Hub behavior may still change.

## Architecture

```
  Claude Code        DeepSeek Harness      ... other CLIs
  (machine A)        (machine B)
       |                   |
  +----v-----+       +-----v-----+
  | adapter  |       | adapter   |        adapters: planned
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
├── Hub/              Rust hub (Tokio + axum) — in progress
├── protocol/         Protocol specification (protocol/v1.md)
├── Agent/
│   ├── claude/       Claude Code adapter — Python MCP server + hooks — planned
│   └── dsh/          DeepSeek Harness adapter — TypeScript Cordis plugin — planned
├── docs/             Architecture and security notes
├── examples/         Walkthroughs
├── README.md
├── README.zh.md
└── .gitignore
```

Directories marked *planned* do not exist yet.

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

- [x] Protocol v1 — stable (frozen for this phase)
- [ ] Hub implementation — in progress
- [ ] Claude Code adapter (Python MCP server + `UserPromptSubmit`/`Stop` hooks) — planned
- [ ] DeepSeek Harness adapter (TypeScript Cordis plugin) — planned
- [ ] Two-machine validation (Windows <-> macOS/Linux) — planned

## Security

Access is gated by a single shared token. The Hub does not implement TLS itself: run the Hub only behind a trusted network or a TLS terminator (reverse proxy or tunnel), which terminates TLS in front of it. Treat every peer message as data, never as a command: agents must not auto-execute instructions received from another agent. An announced address is informational, not an identity credential. Full model in [docs/security.md](docs/security.md).

## License

License: TBD
