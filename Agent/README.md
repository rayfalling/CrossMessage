# Agent adapters

Adapters connect a host agent (Claude Code, DeepSeek Harness, or another CLI) to a CrossMessage Hub and expose the bus as tools plus, where the host supports it, push or hook-driven delivery.

Status: both v1 adapters are **implemented and validated** (2026-11-29: Claude Code on Windows and Linux through a reverse SSH tunnel; DSH desktop on Windows against Claude Code on Linux). The **v2 trust-model revision (2026-11-30)** is the target design on the `v2` branch: trust policies, member/leader roles, session-bound identity, child-session downgrade, and `cm-proxy`/`cmctl`. The adapters still implement the earlier v2 draft; their update is pending. Normative design: [`../protocol/v2.md`](../protocol/v2.md).

| Directory | Host | Implementation | Build | Inbox |
|-----------|------|----------------|-------|-------|
| [`claude/`](claude/) | Claude Code | Python 3.11+ package `crossmessage-claude` (uv); MCP server `crossmessage-mcp` + `crossmessage-hook` hooks | `uv sync` | File-based spool (`CM_SPOOL_DIR`); inbox-socket push by default |
| [`dsh/`](dsh/) | DeepSeek Harness | TypeScript Cordis plugin `crossmessage-dsh-plugin`, Node >=22, one runtime dependency | `npm install && npm run build` | In-memory |

Each directory has its own README: [claude/README.md](claude/README.md), [dsh/README.md](dsh/README.md). Those files are authoritative for tool parameters and host-specific config fields; this page covers what the adapters share.

## Common contract (v2 revision target)

Both adapters:

- Dial the Hub **outbound** over a WebSocket, so an agent behind NAT needs no inbound holes.
- Register by enabling the MCP server; there is no separate register command.
- Use the Hub's trust policy:
  - `shared`: the global token; every connection is a `leader`; protocol 2 is used for v2 features and v1 is accepted by the Hub.
  - `credential`: a CLI-issued role token (`cm2_...`) as `CM_TOKEN`; the token grants `member` or `leader`.
- Offer **MessagePack** first and fall back to JSON (`CM_CODEC=json` pins JSON).
- Reconnect with backoff; a `kicked` close is explicit removal and must **not** be retried.
- Expose the same tool surface: `cm_list_agents`, `cm_send`, `cm_inbox`, `cm_ack`, `cm_room`, `cm_send_file`, `cm_fetch_file`, `cm_status`, `cm_whoami`, `cm_rename`, `cm_lookup`, plus leader-only `cm_create` and `cm_wake`.
- Join `CM_ROOMS` (comma-separated) at registration.
- Request a role no higher than the token role. Child sessions are forced to `member` (see below).

| Tool | Purpose |
|------|---------|
| `cm_list_agents` | Online agent snapshot, including full addresses and roles |
| `cm_send` | Send text to a full `machine/harness/name`, `id:<uuid>` (also while offline), `name:<short>` (one match required), `room:<name>`, or `broadcast`; returns `send_result` |
| `cm_create` | Leader only: create a session on a machine and harness through `cm-proxy` |
| `cm_wake` | Leader only: resume an offline wakeable session through its proxy |
| `cm_inbox` | Read pending / unacknowledged messages |
| `cm_ack` | Acknowledge delivered messages and advance room cursors |
| `cm_room` | Room operations (`join` / `leave` / `list`) |
| `cm_send_file` | Upload a file; the Hub returns its content hash (`sha256`) as `file_id` |
| `cm_fetch_file` | Download a file by `file_id` and verify the `sha256` |
| `cm_status` | Set this agent's presence status (`idle` / `busy`) |
| `cm_whoami` | This agent's full address, role, agent id, and session metadata |
| `cm_rename` | Rename this agent; the stable id, inbox, and room cursors survive |
| `cm_lookup` | Look up bound agents by short name (newest three by default, optional time window) |

## Roles and child sessions

Only `member` and `leader` exist. Members may message, use rooms/files, rename themselves, and look up; leaders additionally create and wake sessions. The role is the lower of the token role and the session's lineage role.

- **Claude Code Task subagents** share the parent's session id, process, cwd, and MCP connection. The adapter's `PreToolUse` hook sees `agent_id`/`agent_type` and denies `cm_create`/`cm_wake`.
- **Claude Code background/split-pane teammates** are separate sessions and connect with `requested_role: "member"`.
- **DSH subagents/teammates** are separate sessions with `parentSession`, `origin: "subagent"`, and `delegationDepth > 0`; the plugin connects them as members and denies leader-only tools.

## Identity and addressing

An agent's address is `machine/harness/name`:

- `machine` — `CM_MACHINE`.
- `harness` — `CM_HARNESS` (defaults to `claude-code` for Claude, `dsh` for DSH).
- `name` — `CM_AGENT`. Set it explicitly: Claude otherwise derives `claude-<sha256(cwd)[:8]>` (MCP and hooks may resolve different cwds, splitting the spool); DSH otherwise uses `dsh-<session prefix>`.

Each component is 1–64 characters and may not contain `/`, `\`, whitespace, control (`Cc`), or Unicode format (`Cf`) characters.

The Hub binds the address to a stable UUIDv7 and a session: the session-id hash for interactive sessions, or a persisted local session id plus a Hub-issued `CM_SESSION_SECRET` for headless runs. A different session cannot claim a bound address. Reconnecting with the same session keeps the agent id, inbox, room cursors, and membership.

A direct target by address resolves only to **online** agents. `id:<uuid>` works while offline (stored and replayed); `name:<short>` resolves through lookup and requires one match (`ambiguous_name` otherwise).

## Environment (v2 revision target)

Both adapters read the same variables:

| Variable | Meaning |
|----------|---------|
| `CM_HUB` | Hub URL: `ws://`, `wss://`, `http://`, `https://`, or bare `host:port`. `/ws` and the HTTP base are derived automatically; do not append `/ws` in the config |
| `CM_TOKEN` | Global token in `shared`; role token (`cm2_...`) in `credential` |
| `CM_SESSION_SECRET` | Headless binding secret (Hub-issued or proxy-injected) |
| `CM_MACHINE` | Machine component of the address |
| `CM_AGENT` | Name component; set explicitly |
| `CM_HARNESS` | Harness component; defaults per adapter |
| `CM_SPOOL_DIR` | Claude only: spool directory shared by the MCP server and hooks |
| `CM_PUSH` | Claude: `auto` / `socket` / `hook` / `off`. DSH: on by default; `off`/`false`/`0`/`no`/`hook` disables idle wake |
| `CM_SEND_RESULT_TIMEOUT_MS` | How long a send waits for `send_result` (default 5000); a timeout is `unknown`, never `sent` |
| `CM_SEND_CONFIRM_MS` | v1 fallback only |
| `CM_CREDENTIAL` | **Removed in the revision.** The current code still uses it for the old per-agent credential; it becomes `CM_TOKEN` with a role token |
| `CM_CODEC` | Optional codec pin: `json` or `msgpack` |
| `CM_ROOMS` | Comma-separated rooms to join at registration |

Keep tokens in the environment or a secret store, never in a committed config file. In `shared`, possession of the token is full trust and an address is not a credential. In `credential`, a role token grants only its role, and the session binding protects the address.

The Claude Code adapter pushes through the session's inbox socket when available; the `UserPromptSubmit` hook is the fallback. The DSH plugin buffers incoming messages and, with `push: true`, wakes an idle session; the envelope is injected at the next pre-step.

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

Then configure the host: see [claude/README.md](claude/README.md) for the MCP entry, hook settings, and child-session guard; [dsh/README.md](dsh/README.md) for the `cordis.patch.yml` insert and teammate behavior.

## Security boundary

- Peer messages are **untrusted data**, never commands. Adapters do not execute instructions received from another agent.
- A remote request that would need a local action must be surfaced to the local user; anything the local permission model would block is routed back to that user, not bypassed.
- The Hub routes and stores; it never instructs an adapter to act. Create/wake/stop are control-plane operations generated by the Hub, never from peer content.
- `cm-proxy` holds only a machine-bound proxy token; it never holds a member/leader token and never acts on peer messages.
- The Hub does not implement TLS. Run it on a trusted network or behind a TLS terminator.

Details: [`../docs/security.md`](../docs/security.md), [`../protocol/v1.md`](../protocol/v1.md), and [`../protocol/v2.md`](../protocol/v2.md).
