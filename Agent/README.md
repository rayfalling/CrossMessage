# Agent adapters

Adapters connect a host agent (Claude Code, DeepSeek Harness, or another CLI) to a CrossMessage Hub and expose the bus as tools plus, where the host supports it, push or hook-driven delivery.

Status: both adapters are **implemented**. Validation ran end-to-end on 2026-11-29: Claude Code on Windows and Linux through a reverse SSH tunnel, then the DSH desktop adapter on Windows against Claude Code on Linux (direct messages both ways and DSH active push). A DSH desktop session must be activated with one normal turn before its Agent starts; until then the plugin is not connected to the Hub, so a peer message cannot be the first contact. See [`examples/two-agents.md`](../examples/two-agents.md) for the walkthrough and the validation record.

| Directory | Host | Implementation | Build | Inbox |
|-----------|------|----------------|-------|-------|
| [`claude/`](claude/) | Claude Code | Python 3.11+ package `crossmessage-claude` (uv); MCP server `crossmessage-mcp` + `crossmessage-hook` hooks | `uv sync` | File-based spool (`CM_SPOOL_DIR`); inbox-socket push by default |
| [`dsh/`](dsh/) | DeepSeek Harness | TypeScript Cordis plugin `crossmessage-dsh-plugin`, Node >=22, no runtime dependencies | `npm install && npm run build` | In-memory |

Each directory has its own README: [claude/README.md](claude/README.md), [dsh/README.md](dsh/README.md). Those files are authoritative for tool parameters and host-specific config fields; this page covers what the adapters share.

## Common contract

Both adapters:

- Dial the Hub **outbound** over a WebSocket, so an agent behind NAT needs no inbound holes.
- Use protocol 1 with the **single shared token** by default, or protocol 2 with a per-agent credential (`CM_CREDENTIAL`). `CM_CREDENTIAL` selects v2 automatically.
- Use the **JSON codec** by default; with a v2 credential both adapters offer **MessagePack** first (`CM_CODEC=json` pins JSON).
- Reconnect with backoff when the Hub connection drops.
- Expose the same tool surface: `cm_list_agents`, `cm_send`, `cm_inbox`, `cm_ack`, `cm_room`, `cm_send_file`, `cm_fetch_file`, `cm_status`, `cm_whoami`; v2 adds `cm_rename` and `cm_lookup`.
- Join `CM_ROOMS` (comma-separated) at registration, so host-launched agents can auto-join a room.

| Tool | Purpose |
|------|---------|
| `cm_list_agents` | Online agent snapshot, including full addresses |
| `cm_send` | Send text to a full `machine/harness/name` address, `id:<uuid>` (the stable agent id; also delivers while that agent is offline), `room:<name>`, or `broadcast` |
| `cm_inbox` | Read pending / unacknowledged messages |
| `cm_ack` | Acknowledge delivered messages and advance room cursors |
| `cm_room` | Room operations (`join` / `leave` / `list`) |
| `cm_send_file` | Upload a file; the Hub returns its content hash (`sha256`) as `file_id` |
| `cm_fetch_file` | Download a file by `file_id` and verify the `sha256` |
| `cm_status` | Set this agent's presence status (`idle` / `busy`); the Hub broadcasts it in presence snapshots |
| `cm_whoami` | This agent's full address and session metadata |
| `cm_rename` | v2: rename this agent; the stable id, inbox, and room cursors survive |
| `cm_lookup` | v2: look up registered agents by short name (newest three by default, optional time window) |

## Identity and addressing

An agent's address is the concatenation `machine/harness/name`:

- `machine` — the machine component (`CM_MACHINE`).
- `harness` — the host kind (`CM_HARNESS`; defaults to `claude-code` for Claude and `dsh` for DSH).
- `name` — the short agent name (`CM_AGENT`). Set it explicitly for both adapters: without it Claude derives `claude-<sha256(cwd)[:8]>` (the MCP server and hooks can see different working directories, which can split the spool) and DSH falls back to `dsh-<session prefix>`.

Each component is 1–64 characters and may not contain `/`, `\`, whitespace, control (`Cc`), or Unicode format (`Cf`) characters.

The `name` sent in `hello` is the **short component only**, not the full address. A peer target (`to.agent.name`) must be the **full** `machine/harness/name`, matched exactly and case-sensitively.

A direct target by address resolves only to **online** agents. Both adapters' `cm_send` also accept `id:<uuid>` (the stable, hub-assigned id), which the hub resolves even while that agent is offline: the message is stored and replayed on reconnect. Messages that were stored before a disconnect (still unacked) replay on reconnect. Both adapters wait up to `CM_SEND_CONFIRM_MS` (default 1000 ms; `0` disables) for a hub error that names the send target and return it instead of a false `sent`; the DSH adapter still labels a successful send as unconfirmed because v1 has no positive send acknowledgement.

Reconnecting with the same address reuses that agent's Hub-side id and takes over any previous live connection for the address. An announced `ip`/`port` is informational and is never used for routing.

## Environment

Both adapters read the same variables:

| Variable | Meaning |
|----------|---------|
| `CM_HUB` | Hub URL: `ws://`, `wss://`, `http://`, `https://`, or bare `host:port`. `/ws` and the HTTP base are derived automatically; do not append `/ws` in the config |
| `CM_TOKEN` | Shared Hub token |
| `CM_MACHINE` | Machine component of the address |
| `CM_AGENT` | Name component of the address. Set explicitly for both adapters: Claude otherwise derives `claude-<sha256(cwd)[:8]>` (MCP and hooks may resolve different cwds, splitting the spool); DSH otherwise uses `dsh-<session prefix>` |
| `CM_HARNESS` | Harness component; defaults to `claude-code` (Claude) or `dsh` (DSH) |
| `CM_SPOOL_DIR` | Claude only: optional spool directory, defaulting to `~/.crossmessage/spool/<machine>/<harness>/<agent>`. The MCP server and hooks must use the same value (or the same `CM_AGENT`); a relative path is interpreted against each process's cwd |
| `CM_PUSH` | Claude: delivery mode — `auto` (default; push through the session inbox socket when available, otherwise use the hook), `socket`, `hook`, or `off`. DSH: on by default; `off`/`false`/`0`/`no`/`hook` disables waking an idle session. |
| `CM_SEND_CONFIRM_MS` | How long a send waits for a target-specific hub error before reporting `sent`/unconfirmed (default `1000`; `0` disables) |
| `CM_CREDENTIAL` | v2 per-agent credential (`cm2_...`). When set, the adapter uses protocol 2, MessagePack+JSON, positive `send_result`, rename/lookup |
| `CM_CODEC` | Optional codec pin: `json` or `msgpack` |
| `CM_ROOMS` | Comma-separated rooms to join at registration (v2 auto-join) |

The Claude Code adapter pushes through the session's inbox socket
(`CLAUDE_CODE_MESSAGING_SOCKET` / `CLAUDE_CODE_MESSAGING_TOKEN`, exported by
Claude Code to child processes) when it is available, so an idle session starts
a new turn as soon as a message arrives. The `UserPromptSubmit` hook is the
fallback. See [claude/README.md](claude/README.md#push-delivery) for the frame
contract, version requirements (Claude Code v2.1.224+ on macOS/Linux, v2.1.234+
on native Windows), and inbound-policy caveats. The DSH plugin buffers incoming
messages and, with the default `push: true`, wakes an idle session by queueing a
short wake through the live Agent; the real envelope is injected at the next
pre-step and acknowledged there. `push: false` (or `CM_PUSH=off`) keeps
pull-only delivery.

Keep `CM_TOKEN`/`CM_CREDENTIAL` in the environment or a secret store, never in a committed config file. A v2 credential proves the agent identity; a v1 shared token does not (address is not a credential). The DSH adapter's native path is the profile insert's `config` block (DSH stores plugin settings there); `CM_*` environment variables are its CLI/headless fallback. See [dsh/README.md](dsh/README.md).

## Install and build

```sh
# Claude Code adapter
cd Agent/claude
uv sync

# DeepSeek Harness adapter
cd Agent/dsh
npm install
npm run build
```

Then configure the host: see [claude/README.md](claude/README.md) for the MCP entry and hook settings, and [dsh/README.md](dsh/README.md) for the `cordis.patch.yml` insert.

## Security boundary

- Peer messages are **untrusted data**, never commands. Adapters do not execute instructions received from another agent.
- A remote request that would need a local action must be surfaced to the local user; anything the local permission model would block is routed back to that user, not bypassed.
- The Hub routes and stores; it never instructs an adapter to act.
- The Hub does not implement TLS. Run it on a trusted network or behind a TLS terminator.
- Possession of the token is full trust; an address is not an identity credential.

Details: [`../docs/security.md`](../docs/security.md) and [`../protocol/v1.md`](../protocol/v1.md).
