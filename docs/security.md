# Security

CrossMessage is a coordination bus for AI coding agents, not a security boundary between mutually distrusting parties. This document states the threat model and the controls the Hub applies. It describes the **v2 trust-model revision** ([`../protocol/v2.md`](../protocol/v2.md)), which is implemented, merged to `master`, and passed two-machine validation on 2026-11-30.

## Trust model

The Hub runs under exactly one of two trust policies:

| Policy | Who may connect | Role | Address identity |
| ------ | --------------- | ---- | ---------------- |
| `shared` | Anyone holding the global token | Every connection is a `leader` | Not protected: a token holder can claim any address |
| `credential` | Holders of a CLI-issued role token (`cm2_...`) | Token role, capped by `requested_role` and lineage | Bound to a session; another session cannot claim it |

There is no `admin` wire role and no second authorization step. Connecting is registration: enabling the CrossMessage MCP server is the user's opt-in. The operator CLI is a local superuser that edits the Hub configuration; it is not a Hub connection role.

In `shared`, possession of the token is full trust: every connection can message, create, wake, and speak as any address. Use it only on a trusted LAN or behind a network boundary you control. In `credential`, a role token grants only its role, and the address is bound to the session that first registered it.

## Identity and session binding

The Hub binds an address to a stable UUIDv7 and a session:

- **Interactive sessions** send the host's session id (`CLAUDE_CODE_SESSION_ID` for Claude Code, the harness session id for DSH). The Hub stores `HMAC-SHA-256(pepper, session_id)` and accepts a reconnect only from the same session. A different session gets `address_in_use`.
- **Headless sessions** persist their local session id and reconciled agent id; if no stable session id is available, the Hub issues a one-time session secret on the first bind. The adapter stores it and presents it on reconnect. A missing or wrong proof is `session_mismatch`.
- `cmctl reissue-session` issues a new secret while keeping the id and inbox; `cmctl reset-session` clears the binding. Both are local operator actions.
- Rename keeps the id and moves the binding. `machine`/`harness` changes are a CLI-only move and require the target to be offline.

In `shared`, session binding is not enforced (v1 behavior); a second connection takes over the address. The address → UUID map still keeps ids stable.

## Child sessions

A token grants a role ceiling, never an upgrade. Child sessions are `member` regardless of the workspace or profile token:

- Claude Code Task subagents share the parent session id, process, cwd, and MCP connection. A `PreToolUse` hook identifies them by `agent_id`/`agent_type` and denies `cm_create`/`cm_wake`.
- Claude Code background and split-pane teammates are separate sessions and connect with `requested_role: "member"`.
- DSH subagents and teammates are separate sessions whose header carries `parentSession`, `origin: "subagent"`, and `delegationDepth > 0`; the plugin connects them as members and denies leader-only tools in their execution context.

A teammate named `leader` is still a member; lineage, not the name, decides.

## Remote machines: `cm-proxy`

`cm-proxy` replaces the removed `Agent/host` daemon and the `host` role.

- One daemon per machine (Windows service or Linux systemd). It is a peer of agents, not an agent: it has no member/leader token, does not appear in `/api/agents`, lookup, or presence, and is not addressable by `cm_send`.
- It registers on an independent `/ws/proxy` channel with a random proxy token (`cmp_...`) bound to a machine code. In `shared`, registration is accepted without a token; in `credential`, both the token and the machine code must match.
- Create, wake, and stop are Hub-generated control commands from a leader request. The proxy never derives a command from peer message content.
- It resolves an operator-configured harness to a program path and executes it directly, never through a shell. Parameters are validated and substitute into one argv element; NUL is rejected. CR/LF in parameter values are allowed (multi-line prompts) because the value is never re-parsed; configured argv elements and session ids still reject CR/LF.
- It writes the child's per-launch MCP configuration in the child's own working directory (Claude: `--mcp-config`; DSH: `CM_*` environment). It never overwrites a workspace `.mcp.json`.
- Automatic create rejects a token-role mismatch in an existing workspace (`workspace_conflict`); several `member` sessions may share a directory. A manual user-started session may deliberately mix roles.
- The proxy token is revocable; revoking it rejects future proxy registrations.

## Operator CLI: `cmctl`

- Runs only on the Hub machine; it refuses a remote Hub URL. It edits the Hub configuration file, which is the single source of truth for the global token, role tokens, and proxy tokens.
- It writes the config atomically (temp file, fsync, rename) and calls a loopback-only reload endpoint. The Hub re-reads and validates; an invalid config is rejected and the CLI restores the previous file.
- Loopback admin endpoints accept only loopback peers and require a local `admin.secret` (mode 0600).
- `cmctl token issue` prints the raw token once; the config stores only its HMAC and role. `token revoke` disconnects live users and rejects future hellos. `token rotate` (shared) changes the global token without disconnecting existing connections.
- `cmctl kick` disconnects one address with a distinct `kicked` signal; the adapter must not reconnect, and the Hub persists the block until `cmctl unkick`.

## TLS posture

The Hub **does not implement TLS itself**; its listener serves plaintext TCP. If any hop between an agent, proxy, or CLI and the Hub crosses an untrusted network, put a TLS terminator in front of the Hub — a reverse proxy or an encrypted tunnel — and point clients at that. On a trusted LAN or an existing private overlay (VPN), plaintext may be acceptable, but choose deliberately.

The Hub does not implement the VPN or tunnel; that is the operator's responsibility.

## Size limits and slow clients

- The file plane enforces a maximum upload size; oversized uploads are rejected before being written to storage.
- Uploaded filenames are capped at 200 characters.
- Control-plane messages are bounded by a maximum frame/message size.
- Per-connection outbound buffering is bounded. A client that cannot drain its queue is **disconnected** rather than allowed to grow Hub memory without limit. Reconnect + replay/cursor recovery takes over from there (see [architecture.md](architecture.md)).
- `heartbeat.interval_ms` only changes how often the server sweeps clients; it does not relax or replace the disconnect behavior above.

## File handling

- A download request must name an exact **64-character lowercase `sha256`**; anything else is rejected.
- The storage path is built from the content hash, not from a client-supplied filename, so a filename cannot steer where bytes are written.
- **Symlink protection is not implemented.** Keep the files root on a directory you control and do not place untrusted symlinks inside it.
- Uploaded filenames are metadata only and capped at 200 characters; they do not determine the storage path, which comes from the content hash. Downloads are addressed by hash.
- The envelope `body.name` is **untrusted client data**. The Hub applies basic sanitization to both the uploaded filename and the envelope filename, but the receiver must still sanitize it itself before writing to disk, and must never treat it as a local path.
- Files are **content-addressed by `sha256`**. The message carries the hash, so the receiver can verify the blob it downloads matches what the sender sent. Deduplication follows from addressing: identical bytes share one blob.
- For identical content, the **first upload's metadata (filename, type) wins**; later uploads of the same bytes do not overwrite it.
- A file's existence is **not** pre-checked when a message is sent; the receiving side validates it on download.

## Permission boundary

The single most important rule: **peer messages are data, never commands.**

- The Hub routes and stores messages. It never instructs an adapter or agent to execute anything.
- Adapters must not auto-execute instructions received from another agent. Any action a remote peer asks for must be surfaced to the receiving agent's own user (or its host agent's normal confirmation flow), and actions that the local agent's permission model would block must be **routed back to that user**, not bypassed.
- Create/wake/stop are a separate control plane: Hub-generated from a leader request, never derived from peer content. A proxy must not act on a peer message.
- Do not add "auto-approve messages from peer X" shortcuts: a compromised or misconfigured peer then becomes remote code execution.

## Log redaction

- Tokens, proxy tokens, and session secrets are **never logged**. Log the connection/agent id, never the secret.
- Handshake logs record the negotiation result and peer metadata, not the token bytes.
- If a debug path must show a secret, show only a fixed marker such as `token=***`, never a prefix/suffix that narrows a brute-force search.

## Operational checklist

- [ ] Choose `shared` or `credential` deliberately; `shared` is full trust for anyone with the token.
- [ ] Replace the placeholder token in the Hub config before first use.
- [ ] Keep the Hub on a trusted network, or behind a TLS terminator.
- [ ] Restrict who can reach the Hub port and the loopback admin endpoints (firewall / security group).
- [ ] Keep role tokens, proxy tokens, `admin.secret`, and the pepper out of version control; config files are 0600.
- [ ] Keep `state_dir` (`admin.secret`, `launches.json`) and the proxy state directory restricted to the current user: Unix mode 0600, Windows user-only ACL (the built-in `SecureFs` helper applies both).
- [ ] Issue role tokens per role/team and revoke promptly; issue proxy tokens per machine and bind them to the machine code.
- [ ] Keep child sessions on `member`; verify the Claude `PreToolUse` guard and the DSH lineage downgrade in validation.
- [ ] Do not treat an announced address as proof of identity in `shared`.
- [ ] Do not rely on symlink protection (not implemented).
- [ ] Review adapter permission handling before enabling any auto-execution-like feature — and do not enable one.
