# CrossMessage remote host (`cm-host`)

`cm-host` is the daemon that runs on a controlled machine. It connects outbound
to the Hub with a `host`-role credential, registers its launch templates, and
executes only those templates when the Hub sends a `host_cmd`. Peer messages
never trigger a launch: the control plane is Hub-generated from an admin HTTP
request (or an authorized wake).

## Build

```sh
cargo build --release --manifest-path Agent/host/Cargo.toml
```

## Configure

Copy [`cm-host.example.toml`](cm-host.example.toml), replace the credential, and
adjust the templates. The credential must have role `host` (see the Hub's
`[auth.credentials]`). Keep the file `0600`.

```sh
cm-host --config cm-host.toml
```

## Launch templates

- `program` + `argv` are executed directly, never through a shell. Each argv
  element is one argument; placeholders such as `{prompt}` are replaced inside
  a single element.
- `params` declares the only accepted parameters (`required`, `max_len`,
  optional `pattern`). Undeclared placeholders or parameters are rejected; NUL
  and newline are always rejected.
- `env_allow` lists the parent environment variables passed to the child. The
  host also injects `CM_HUB`, `CM_CREDENTIAL`, `CM_MACHINE`, `CM_HARNESS`,
  `CM_AGENT`, and `CM_ROOMS`.
- `rooms` (and the launch request's room) are injected through `CM_ROOMS`; both
  adapters join them at registration.
- `resume_argv` is used for wake; `{session}` is the session reference reported
  by the adapter (`CLAUDE_CODE_SESSION_ID` for Claude Code).
- `max_runtime_ms` and `max_launches` bound resource use.

## Hub API

```text
GET  /api/hosts
GET  /api/hosts/{host_id}/launches
POST /api/hosts/{host_id}/launches            {"template","room?","params?","label?"}
POST /api/hosts/{host_id}/launches/{id}/stop
POST /api/agents/{agent_id}/wake
```

All require an admin credential except wake, which an authorized agent may also
call. A launch creates the child identity and a per-launch credential on the Hub
(host auto-issuance); the host injects them into the child environment.

## Security

- Only operator-defined templates run. No request field becomes a shell command
  or an extra argv element.
- The host does not act on peer `msg` content.
- Run the daemon under a dedicated OS user and keep its credential in the config
  file, not in shell history.
