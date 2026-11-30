# `cm-proxy`

The CrossMessage machine-level proxy (protocol v2 §12). One daemon per
machine; it replaces the removed `Agent/host` and the `host` role.

- Registers on the independent `/ws/proxy` channel with a machine-bound proxy
  token (`cmp_...`) or without one in `shared`.
- Is a peer of agents, not an agent: it holds no member/leader token, never
  appears in lookup/presence, and is not addressable by `cm_send`.
- Receives only Hub-generated `proxy_cmd` frames: `create`, `wake`, `stop`.
  It never acts on peer message content.
- Executes a configured harness program directly (no shell), validates
  parameters, and reports `proxy_result` / `proxy_event`.

## Build and run

```sh
cd Agent/proxy
cargo build --release
cp cm-proxy.example.toml cm-proxy.toml
# edit cm-proxy.toml, then chmod 600
./target/release/cm-proxy --config cm-proxy.toml
```

`RUST_LOG` controls daemon logging (`info` by default). Tokens, proxy tokens,
and session secrets are never logged. Run the proxy as a Windows service or a
systemd unit; it reconnects with exponential backoff. A `kicked`,
`token_revoked`, `unauthorized`, `proxy_machine_mismatch`, or
`protocol_mismatch` rejection stops the daemon instead of retrying.

## Configuration

`cm-proxy.example.toml` documents every field. In short:

| Section | Purpose |
| --- | --- |
| `[proxy]` | Hub URL, proxy token, machine/name/machine code, launch limits, reconnect and log options. |
| `[[harness]]` | Name, `program`, `argv`, `resume_argv`, `config_mode`, `default_cwd`, `env_allow`, limits, parameter specs. |

- `program` is executed directly into `argv` elements. A `{param}` value is
  substituted inside a single argv element and is never re-parsed; NUL is
  rejected. CR/LF are allowed in parameter values (for multi-line prompts)
  because a value is never re-parsed; configured `argv`/`program` elements and
  session ids still reject CR/LF.
- Parameters are validated against `required`, `max_len`, and `pattern`.
  Undeclared parameters and placeholders are rejected.
- `prompt` is a create field, not a `params` entry. A harness opts in by
  declaring `[harness.params.prompt]`; otherwise the prompt is unused and no
  error is raised. The `params.prompt` value then substitutes into `{prompt}`.
- `config_mode = "claude-mcp-config"` writes
  `<cwd>/.crossmessage/<launch_id>/mcp.json` (mode 0600 on Unix) and appends
  `--mcp-config <path> --strict-mcp-config`. It needs `mcp_command` and
  `mcp_args` for the CrossMessage MCP server.
- `config_mode = "dsh-env"` only injects the environment.
- Injected environment: allowlisted variables plus `CM_HUB`, `CM_TOKEN`,
  `CM_MACHINE`, `CM_HARNESS`, `CM_AGENT`, `CM_ROOMS`, and
  `CM_SESSION_SECRET`. Nothing else is inherited.
- `resume_argv` defines wake; `{session}` is the Hub-recorded session id.
  The proxy reuses the launch's recorded cwd, environment, and secret.
- Headless Claude Code denies MCP tool calls unless the tools are allowlisted.
  Running as root also rejects `--dangerously-skip-permissions`, so pass
  `--allowedTools mcp__crossmessage__cm_whoami ...` for every tool the child
  needs (see `cm-proxy.example.toml`). Without it the child connects and
  registers but cannot send, fetch files, or call any other MCP tool.
- Launch records persist in `state_dir/launches.json` (default `config` next to
  the executable, or the platform state directory when that is not writable).
  A proxy restart keeps launches resumable; the file is restricted to the
  current user (Unix 0600, Windows user-only ACL).
- The create `cwd` must be canonical; the proxy rejects `.`/`..`, trailing
  separators, or symlinked forms and reports the resolved path in the error.
- The proxy config holds the `cmp_` token; on Unix it must be mode 0600 and is
  tightened at startup.

## Wire frames

Proxy → Hub:

```json
{"t":"proxy_hello","protocol":2,"machine":"linux-01","name":"runner-1",
 "machine_code":"<hex>","token":"cmp_... or empty",
 "harnesses":[{"name":"claude-code","headless":true}]}
{"t":"proxy_result","request_id":"h-9","launch_id":"...","status":"accepted"}
{"t":"proxy_result","request_id":"h-9","launch_id":"...","status":"rejected",
 "code":"harness_unsupported","message":"..."}
{"t":"proxy_event","launch_id":"...","state":"running","pid":1234,
 "started_at":1763000000000}
{"t":"proxy_event","launch_id":"...","state":"exited","exit_code":0}
```

States: `starting` (after `accepted`), `running` (process spawned), then
`exited`, `failed`, or `stopped`. `unreachable` is Hub-side.

Rejection codes the proxy emits: `invalid_launch_id`, `harness_unsupported`,
`missing_agent`, `invalid_agent`, `missing_token`, `invalid_cwd`,
`invalid_rooms`, `invalid_params`, `config_failed`, `log_failed`,
`max_launches`, `already_running`, `launch_not_found`, `not_running`,
`not_wakeable`.

## Stop and wake

- `stop` sends SIGTERM on Unix (Windows: `TerminateProcess`), waits
  `stop_grace_ms`, then kills the process and reports `stopped`.
- `wake` requires a recorded launch and a session id, runs `resume_argv`, and
  keeps the same launch id. A launch record survives proxy-channel reconnects.

Launch records are kept in memory only. After the proxy process restarts, a
wake for a launch started before the restart is rejected with
`launch_not_found`; the Hub should re-create the session in that case.

## Tests

```sh
cargo test
cargo clippy -- -D warnings
cargo fmt --check
```
