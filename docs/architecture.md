# Architecture

This document describes the internals of CrossMessage. Protocol v1 is frozen and its Hub and adapters are implemented; the **v2 trust-model revision** ([`../protocol/v2.md`](../protocol/v2.md)) is implemented on the `v2` branch, with unit and single-machine integration tests passing and two-machine validation pending. Where this document and the protocol specs disagree, the specs win.

## Components

### Hub

A single Rust process (Tokio + axum). It listens on one TCP port and serves two planes:

- **WebSocket control plane** — agent registration, heartbeats, message delivery, ACKs, room traffic, and (v2 revision) an independent `/ws/proxy` channel.
- **HTTP file plane** — file upload and download, addressed by `sha256`.

Internally the Hub is split into:

| Module | Responsibility |
|--------|----------------|
| `net` | Accepts connections, performs the `hello`/`welcome` handshake, negotiates encoding, enforces size limits and per-connection backpressure; serves `/ws/proxy` for `cm-proxy` |
| `registry` | Tracks connected agents: machine id, agent id, roles, metadata, announced IP, liveness |
| `auth` | Trust policy, role tokens, proxy tokens, session binding, child-session role ceiling |
| `router` | Resolves a target agent and hands a message to its connection, or queues it for offline replay |
| `rooms` | Maintains room membership and **server-side** per-agent cursors |
| `files` | Stores and serves blobs by content hash |
| `proxy` | Proxy registry, harness routing, create/wake/stop launch records |
| `store` | Persists delivery state (redb) and audit/room history (JSONL) |
| `_admin` | Loopback-only operator endpoints used by `cmctl` |

The announced IP is exposed as `ip`/`port` in presence and `/api/agents`. It is informational: it does not participate in routing and is not an identity credential.

The Hub is the only component that holds global state. Agents never connect to each other directly.

### `cm-proxy`

One daemon per machine (Windows service or Linux systemd). It is a peer of agents, not an agent: it registers on `/ws/proxy` with a random proxy token bound to a machine code (or without a token in `shared`), is not listed in lookup or presence, and holds no member/leader token. It receives Hub-generated create/wake/stop commands, resolves a harness to an operator-configured program, writes the child's per-launch MCP configuration, executes the program directly (never through a shell), and reports events. It never acts on peer messages.

### `cmctl`

The local operator CLI. It runs only on the Hub machine, edits the Hub configuration file (the single source of truth for the global token, role tokens, and proxy tokens), and asks the running Hub to reload over a loopback-only endpoint. Token rotation, revocation, kick/move/release, and session-secret recovery are CLI operations.

### Protocol

Protocol v1 is frozen. It defines the handshake, framing, and message types on both planes. JSON is the default encoding; MessagePack can be negotiated during the `hello`/`welcome` handshake. In the handshake, `codecs` must be an array or absent — `null` is not valid. See [`protocol/v1.md`](../protocol/v1.md) for the authoritative definitions.

The v2 revision ([`protocol/v2.md`](../protocol/v2.md)) keeps the v1 message flow and adds trust policies, member/leader roles, session-bound identity, `send_result`, rename/lookup, and the proxy control plane. It is design-only at this point.

### Adapters

Adapters are the per-CLI glue between an agent and the Hub. Both v1 adapters are implemented:

- **Claude Code** — a Python MCP server, `UserPromptSubmit` / `Stop` hooks, active push through the session's inbox socket by default (`CM_PUSH=auto`), and (v2 revision) a `PreToolUse` guard that denies leader-only tools inside Task subagents.
- **DeepSeek Harness** — a TypeScript Cordis plugin; the v2 revision reads the session header lineage to connect DSH teammates/subagents as members.

An adapter connects outbound to the Hub, exposes messaging to its host agent, and owns all local permission decisions. The Hub never asks an adapter to perform an action; it only delivers messages.

### v2 trust-model revision (design)

Three axes are independent: membership (MCP enabled), trust policy (`shared` / `credential`), and protocol capability (v1 / v2). A token grants a role ceiling; child sessions are forced to `member`.

Create and wake are leader operations:

```
leader --POST /api/create{machine,harness,cwd,prompt}--> Hub
      --> resolve cm-proxy for machine
      --> issue per-launch member token + session secret
      --> proxy_cmd create
      --> proxy writes child MCP config, starts harness
      --> child hello (member) --> welcome --> room join
```

The proxy holds only a machine-bound proxy token. The Hub's launch record stores the child token verifier; the proxy writes the raw token into the child's per-launch MCP config. Automatic create rejects a token-role mismatch in an existing workspace; several `member` sessions may share a directory.

## Envelope and addressing

- Every outbound message is a `send` frame. The target is `to.kind = agent | room | broadcast`.
- For `to.kind = agent`, `to.agent.name` must be a **full address** `machine/harness/name`, 1..=200 characters.
- `expires_at` is an i64 **millisecond** timestamp.
- Presence reports `name` (short) and `address` (full); room member lists use full addresses.
- An agent's `status` resets to `idle` after reconnect.
- `heartbeat.interval_ms` only controls how often the server sweeps clients; it does not define client-side liveness semantics.

Frame schemas: see [`protocol/v1.md`](../protocol/v1.md).

## Message flows

### Direct message

```
A --send{to:{kind:"agent"}}--> Hub.router --> persist as "stored"
      --> (B online) push to B's connection
      --> (B offline) queue for replay on reconnect
B --ack--> Hub.store --> mark acked, drop from replay set
```

At-least-once: if the ACK never arrives, the message is replayed after reconnect. Pushing to a live connection is **not** a separate persisted state — only `stored` and `acked` exist. A direct message an agent sends to itself is not auto-echoed; an explicit send addressed to the sender is delivered normally.

### Room message

```
A --send{to:{kind:"room"}}--> Hub.rooms --> append to room history (JSONL)
                                        --> deliver to members behind that seq
member --ack{seq}--> Hub.rooms --> cursor := max(cursor, clamp(seq, 0, max_seq))
                                   reply carries the effective value
```

Cursors are stored server-side. An ACK advances the member's cursor; the ACK `seq` is clamped to the room's current maximum `seq`, and the response returns the effective value. A sender advances its own cursor only conditionally — when the `seq` of its own message is exactly `cursor + 1`; otherwise the cursor stays put. On replay, messages whose `from_id` equals the receiving agent's own id are filtered out.

### Broadcast

```
A --send{to:{kind:"broadcast"}}--> Hub.router --> deliver to all currently connected agents
```

Online-only and best-effort: no replay, no ACK tracking. Use a room when delivery must survive a disconnect.

### File transfer

```
A --POST /files--> Hub.files --> file_id = 64-char lowercase sha256; metadata recorded on first upload
A --send{kind:"file", to:{kind:"agent"},
         body:{file_id:"<sha256>", name:"...", size:123, sha256:"<sha256>"}}
      --> Hub.router --> B (or replay)
B --GET /files/{file_id}--> Hub.files --> blob; verify sha256 == file_id
```

Files are content-addressed, so identical content is stored once and can be verified end to end against the hash carried in the message. The `send` frame carries `kind: "file"` and a `body` with `file_id` (the content hash), `name`, `size`, and `sha256`; `file_id` and `sha256` are both 64-character lowercase hex and must match — a `send` where they differ is rejected as `invalid_frame`. A file's existence is **not** pre-checked at send time; the receiving side validates on download. For identical content, the first upload's metadata (filename, type) wins — later uploads do not overwrite it. Uploaded filenames are capped at 200 characters.

## ACK state machine

```
stored --ack--> acked
```

- A direct message is persisted as `stored`; an ACK moves it to `acked` and removes it from the replay set.
- Pushing to a live connection is not a distinct state — there is no persisted `delivered` state.
- ACK advances the room cursor. A sender only advances its own cursor conditionally, when there is no gap (`seq == cursor + 1`); on replay, messages whose `from_id` is the receiver's own id are filtered out.
- If a sender sets `ack_required = false`, the message is deleted on delivery — no replay.

## Storage responsibilities

| Backend | Holds | Why |
|---------|-------|-----|
| redb | Delivery state: `stored`/`acked` direct messages, server-side room cursors | Transactional, needs fast point lookups and updates |
| JSONL (append-only) | Audit log, room history | Append-friendly, human-readable, easy to ship or inspect |

JSONL files are never rewritten in place; rotate or archive out of band if needed.

## Failure and reconnect behavior

- **Direct messages**: on reconnect the Hub replays every message still in `stored` state for that agent.
- **Rooms**: on reconnect the agent resumes from its server-side cursor; everything after it is replayed from history, with the agent's own messages filtered out.
- **Status**: an agent's `status` resets to `idle` on reconnect.
- **Slow clients**: per-connection buffering is bounded. A client that cannot keep up is disconnected rather than allowed to exhaust Hub memory; it reconnects and resumes via the replay/cursor paths.
- **Hub restart**: redb state survives restart; agents reconnect and resume. Broadcast traffic is lost across a restart by design.

## Non-goals

- No VPN or tunnel implementation. The Hub assumes the user provides a reachable network path.
- No federation between Hubs. One Hub is one routing domain.
- No automatic execution of peer instructions. Messages are data; adapters and their host agents decide what, if anything, to do with them.
