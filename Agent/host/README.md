# Deprecated: `cm-host` (remote-host daemon)

**Status: deprecated and removed by the v2 trust-model revision (2026-11-30).**
The code in this directory implements the superseded 2026-11-29 design: a
privileged `host`-role agent that holds a Hub credential and launches templates.
The `host` role no longer exists; do not extend this component.

`cm-proxy` replaces it ([`../../protocol/v2.md`](../../protocol/v2.md) §12).
The current code and this README remain only until the proxy lands; they will be
removed.

## What `cm-host` did (for migration reference)

- Connected to the Hub with a `host`-role credential and registered launch
  templates.
- Received Hub-generated `host_cmd` launch/stop/wake commands.
- Ran a template's `program`/`argv` directly (never through a shell), injected
  `CM_*` environment values, enforced runtime limits, and reported
  `host_result`/`host_event`.
- Did **not** write MCP configuration files; children relied on the template
  environment and their own MCP config.

## What `cm-proxy` is instead

- One daemon per machine (Windows service or Linux systemd); a peer of
  leader/member agents, not an agent.
- Registers on an independent `/ws/proxy` channel with a random proxy token
  (`cmp_...`) bound to a machine code. In `shared`, registration is accepted
  without a token; in `credential`, the token and machine code must match.
- Holds **no member/leader token**. It never appears in `/api/agents`, lookup,
  or presence, and is not addressable by `cm_send`.
- Receives Hub-generated create/wake/stop commands for a leader request.
- Resolves a requested harness to its configured program path, starts it in a
  dedicated working directory, writes the child's per-launch MCP configuration
  (Claude: `--mcp-config`; DSH: `CM_*` environment), and reports events.
- Reuses the same child session id and secret on wake so the agent keeps its id,
  address, inbox, and room cursors.

The proxy executes only operator-configured harness programs, directly, without
a shell, and never acts on peer message content. See
[`../../protocol/v2.md`](../../protocol/v2.md) §12 for the normative design.
