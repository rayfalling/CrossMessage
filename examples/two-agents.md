# Example: two agents across two machines

> **v1 shared-token walkthrough.** This document records the validated v1
> deployment. The v2 trust-model revision (`protocol/v2.md`) changes
> authentication to `shared` / `credential` trust policies with member/leader
> roles, binds addresses to sessions, replaces the remote host with `cm-proxy`,
> and adds the local `cmctl` operator CLI. It remains useful for a `shared`
> deployment; use `protocol/v2.md` for the revised flow. The revised model was
> validated across two machines on 2026-11-30.

This walkthrough connects **Claude Code on Windows** (machine A) to **DeepSeek Harness on macOS or Linux** (machine B) through one Hub, then exchanges direct messages in both directions, a room message, and a file.

The adapters are implemented, and this procedure was run end-to-end on 2026-11-29 (see [Validation record](#validation-record-2026-11-29)). Anything in angle brackets is a placeholder, and any path that points at a checkout is local to your machine — adjust it to your clone location.

## 1. Start the Hub on machine A

Both machines need a network path to the Hub's TCP port: LAN, a VPN/overlay, or a tunnel. CrossMessage does not create that path, and the Hub has no TLS, so keep it on a trusted network or behind a TLS terminator.

Choose the listen address and token in `Hub/hub.example.toml`:

- `[server] bind` — the default `127.0.0.1:8787` is reachable only from machine A. Bind a LAN/VPN address (or `0.0.0.0:8787`) so machine B can connect. The port comes from this file.
- `[auth] token` — replace the placeholder with a long random token (the example config suggests `openssl rand -hex 32`). Alternatively set `CM_HUB_TOKEN`; precedence is CLI > environment > TOML > defaults. Keep it out of the repository and shell history.

From the repository root:

```sh
cargo run --manifest-path Hub/Cargo.toml --release -- --config Hub/hub.example.toml
```

Check liveness on machine A:

```sh
curl http://127.0.0.1:8787/health
```

Then from machine B (use the address machine B actually reaches — LAN IP, VPN IP, or tunnel host):

```sh
curl http://<machine-a-lan-or-vpn-ip>:8787/health
```

Both must succeed. If the remote check fails, check in order: the `bind` value, the Windows Firewall inbound rule for the port (scope it to the LAN/VPN subnet, not to the public internet), and the VPN/tunnel route.

## 2. Configure Claude Code on machine A

Install the adapter (Python 3.11+ and uv required):

```powershell
cd F:\CrossMessage\Agent\claude   # local path — adjust to your checkout
uv sync
```

Set the adapter environment in the shell that will start Claude Code. Hook processes inherit this shell environment; the MCP server also gets values from its own `env` block, so keep the two consistent:

```powershell
$env:CM_HUB = "ws://<machine-a-lan-or-vpn-ip>:8787"
$env:CM_TOKEN = "<shared token>"
$env:CM_MACHINE = "workstation-01"
$env:CM_AGENT = "builder"
$env:CM_SPOOL_DIR = "F:\CrossMessage\spool"   # optional; must match the MCP entry
```

If you omit `CM_SPOOL_DIR`, it defaults to `~/.crossmessage/spool/<machine>/<harness>/<agent>`. The MCP server and hooks must resolve the same value, so set `CM_AGENT` explicitly and prefer an absolute `CM_SPOOL_DIR`; a relative path is interpreted against each process's cwd.

Start from the shipped examples:

- MCP server — copy `Agent/claude/examples/mcp.json` into the project `.mcp.json` (or your user-level MCP config) and set the `env` block. Keep the token out of the file by expanding it from the environment:

```json
"env": {
  "CM_HUB": "ws://<machine-a-lan-or-vpn-ip>:8787",
  "CM_TOKEN": "${CM_TOKEN}",
  "CM_MACHINE": "workstation-01",
  "CM_AGENT": "builder",
  "CM_SPOOL_DIR": "F:\\CrossMessage\\spool"
}
```

- Hooks — copy `Agent/claude/examples/settings.json` into `.claude/settings.json` (project) or your user settings. It wires `UserPromptSubmit` to `uv run --directory <repo>/Agent/claude crossmessage-hook user-prompt-submit` and `Stop` to `uv run --directory <repo>/Agent/claude crossmessage-hook stop`; replace `<repo>` with the absolute path to your checkout.

Restart Claude Code so it loads the MCP server and hooks, then verify in the session:

- `cm_whoami` returns the full address `workstation-01/claude-code/builder`.
- `cm_list_agents` runs without an authentication error (machine B is not connected yet, so only A appears).
- `cm_whoami` also reports `push: {"mode": "auto", "socket": true}` when active push is available. With `socket: false`, incoming messages wait for the hook fallback.

If you set `CM_*` only inside `.mcp.json`, the hooks will not see them — the hook process is a separate process started from the shell. Export them there (as above) or configure them at the user level.

## 3. Configure DeepSeek Harness on machine B

Build the plugin (Node >=22):

```sh
cd ~/CrossMessage/Agent/dsh   # local path — adjust to your checkout
npm install
npm run build
```

Add the plugin to `cordis.patch.yml` with an insert that references the built file and carries the Hub settings in its `config` block. The URL is a local absolute path on machine B; DSH stores plugin settings in this profile file:

```yaml
- insert:
    - id: crossmessage
      name: "file:///home/<you>/CrossMessage/Agent/dsh/dist/index.js"
      config:
        hub: "ws://<machine-a-lan-or-vpn-ip>:8787"
        token: "<shared token>"
        machine: "macbook"
        harness: "dsh"
        # agentName: "main"   # optional; each session derives one otherwise
        # push: true          # wake an idle session on a peer message (default)
```

The insert structure and `id` match [`Agent/dsh/cordis.patch.example.yml`](../Agent/dsh/cordis.patch.example.yml); only the absolute path and values differ. On a Windows host the shipped example uses `file:///F:/CrossMessage/Agent/dsh/dist/index.js`.

Restart the harness. For CLI/headless runs that cannot pass a profile `config` block, export the same values in the process environment instead:

```sh
export CM_HUB="ws://<machine-a-lan-or-vpn-ip>:8787"
export CM_TOKEN="<shared token>"
export CM_MACHINE="macbook"
export CM_AGENT="main"
# CM_HARNESS defaults to dsh
```

Verify:

- `cm_whoami` returns `macbook/dsh/main`.
- `cm_list_agents` now lists both `workstation-01/claude-code/builder` and `macbook/dsh/main`.

## 4. Exchange messages

Both adapters are online now, so this is the first point where `cm_send` can reach a peer. Use the **full address** in every peer target; the short agent name is not enough. Addresses are matched exactly and case-sensitively. Both adapters also accept `id:<uuid>` (the stable hub-assigned id from `cm_list_agents`); use it when the peer may be offline, because the hub stores the message and replays it on reconnect.

With the Claude Code adapter's default `CM_PUSH=auto`, a direct message is pushed into the receiving session's inbox socket: an idle session starts a new turn immediately, even though nobody typed a prompt. The DSH adapter similarly wakes an idle session by default (`push: true`) and injects the envelope at the next pre-step; `push: false`/`CM_PUSH=off` keeps pull-only delivery. `cm_inbox` is still useful to peek at the spool, to consume messages explicitly, and for sessions running with push disabled (or when a push was held by the session's inbound policy).

**Direct message, A -> B.** On machine A, take the full address from `cm_list_agents` and call `cm_send` with that as the target. On machine B, `cm_inbox` shows a message from `workstation-01/claude-code/builder`; acknowledge it with `cm_ack`.

**Direct message, B -> A.** Repeat in the other direction and acknowledge on machine A.

**Room.** Have both agents join the same room with `cm_room` (for example `build`), and confirm with the room `list` that both full addresses are members. Send a message to the room using the adapter's room target (at the protocol level this is `to.kind = "room"`); both agents should receive it. Room progress is per-agent and advances on `cm_ack`, so a restarted agent resumes after its last acknowledged sequence.

**File.** On machine A, send a small file with `cm_send_file` and note the returned `file_id` (the 64-character lowercase hex `sha256` of the content). On machine B, find the file message with `cm_inbox`, then download it with `cm_fetch_file` to a local path. Verify the hash locally:

```powershell
# Windows
Get-FileHash -Algorithm SHA256 .\received.bin
```

```sh
# macOS
shasum -a 256 received.bin

# Linux
sha256sum received.bin
```

The output must match the `file_id` the sender reported. The value is the same hash regardless of case, and `Get-FileHash` prints uppercase — compare case-insensitively.

When both directions, the room exchange, and the file hash all pass, this run completes the two-machine validation.

## 5. Troubleshooting

| Symptom | Check |
|---------|-------|
| Connection rejected with `unauthorized` | Token mismatch. Compare the value in the adapter process with `[auth] token` / `CM_HUB_TOKEN` on the Hub; watch for whitespace and for the token being set in the shell but not in the MCP `env` (or the reverse). |
| `cm_send` cannot find the peer | `to.agent.name` must be the full `machine/harness/name` (`macbook/dsh/main`), exact case. Re-read it from `cm_list_agents`; `CM_AGENT` changes the address. For a peer that may be offline, use `id:<uuid>`: a direct send by address resolves only to online agents, while an id target is stored and replayed. |
| Connection refused or reset | `CM_HUB` must be `ws://`, `wss://`, `http://`, `https://`, or bare `host:port`, with no `/ws` suffix (`/ws` and the HTTP base are derived automatically). Check the Hub is listening on an address machine B can reach, the firewall rule, and the VPN/tunnel route. |
| Connection drops, then recovers | The adapters reconnect with backoff. A reconnect with the same address takes over the previous live connection; do not run two instances with the same address. Watch the Hub log for the disconnect reason. |
| Claude hook never surfaces a message | First check `cm_whoami` → `push`: with `socket: true` the message should arrive without a prompt. If `socket: false` (push unavailable), the hook process inherits the shell environment, not `.mcp.json`. Export the same `CM_*` values, and make `CM_SPOOL_DIR` identical in the MCP entry and the shell — or leave it unset so both use the same default and set `CM_AGENT` explicitly. Confirm the `uv run --directory <repo>/Agent/claude crossmessage-hook ...` commands in your settings point at the checkout. In an interactive session, project hooks from settings files also stay disabled until the workspace is trusted. |
| DSH plugin does not load | Re-run `npm run build`; confirm the patch URL is an absolute `file://` URL to an existing `dist/index.js` on that machine; Node must be >=22; restart the harness. |
| File download hash mismatch | The download was corrupted or truncated. Retry; the receiver must always verify `sha256` against the message's `file_id` and must treat the sender-supplied filename as metadata, not a path. |
| TLS error at a proxy | The Hub is plaintext. Terminate TLS at the proxy/tunnel and point `CM_HUB` at the endpoint that proxy exposes. |

## Validation record (2026-11-29)

The walkthrough above was run end-to-end with the Claude Code adapter on both
machines:

- Hub on Windows (`127.0.0.1:8787`), reached from the Linux host through an SSH
  reverse tunnel (`ssh -N -R 127.0.0.1:8787:127.0.0.1:8787 ...`).
- Machine A: Windows, `workstation-01/claude-code/builder`.
- Machine B: Ubuntu 26.04 Linux VPS, `au-server/claude-code/remote`.
- Both adapters used the default inbox-socket push (`CM_PUSH=auto`,
  `push.socket=true`).

| Case | Observed |
|------|----------|
| Direct A -> B | New turn on B 347 ms after `send`; `direct_ack` after 1.1 s |
| Direct B -> A | New turn on A 16 ms after `send`; `direct_ack` after 228 ms |
| Room (`local-test`) | Both members; new turn 17 ms after `send_room`; `room_ack` advanced to seq 1 after 121 ms |
| File message | Envelope pushed to A; `cm_fetch_file` downloaded it and the receiver's sha256 matched the `file_id` |
| Offline replay | A's MCP server was stopped; a direct message addressed by **agent id** was stored (`send_direct_offline`); on reconnect the welcome reported `pending: 1`, the message was pushed 44 ms later, and acked within 1 s |

Delivery limits observed in this run:

- A direct target by **full address** resolves only to online agents. The Hub
  stores a message for an offline agent when the target is its **agent id**.
  Both adapters now accept `id:<uuid>` for that purpose (added after this run;
  the validation itself used the raw protocol for the offline case). Sending to
  an offline peer by address still returns `unknown_agent`. Previously stored,
  unacked messages replay on reconnect.
- Sends wait up to `CM_SEND_CONFIRM_MS` (default 1000 ms) for a target-specific
  hub error and return it instead of a false `sent`. A timeout means no error
  was observed, not a delivery guarantee.
- Project hooks from settings files were held back in both interactive sessions
  until the workspace was trusted. Push delivery does not depend on that trust,
  and it was the path used for every case above.

### DSH side (same day)

The DSH desktop adapter on Windows was then validated against Claude Code on
the Linux host, using the profile `config:` block (no environment variables):

- DSH session: `workstation-01/dsh/dsh-f657d4e2`.
- Claude Code: `au-server/claude-code/remote`.

| Case | Observed |
|------|----------|
| DSH -> Claude | New turn on Claude 866 ms after `send`; `direct_ack` after 1.0 s |
| Claude -> DSH | Buffered, then injected by the pre-step on the next turn; `direct_ack` after the injection |
| DSH active push | An idle session was woken without a prompt: the wake was spliced into `next-turn`, `turn/start` began immediately, the peer envelope was injected by the pre-step, `direct_ack` followed 17 ms later, and the model replied 2.7 s after `send` |
| DSH offline replay | A fixed `agentName` headless session exited; a direct message addressed by **agent id** was stored (`send_direct_offline`); the next headless run reconnected with `pending: 1`, injected it at the pre-step, acked 163 ms later, and the model reported `dsh-offline-replay-1` |

DSH boundary observed:

- A restored Desktop session starts its Agent only on its first normal turn.
  Opening the app or the session is not enough: until that activation the
  plugin is not connected to the Hub, so a peer message cannot wake it. Send
  one ordinary message after opening the session; push works from then on.
- Stable ids across runs require a fixed `agentName` (in the profile `config`
  or `CM_AGENT`); otherwise each session derives a different address and id.

Remember: peer messages are data, not commands. Never wire an adapter to auto-execute remote instructions; a blocked action must be routed to the local user.
