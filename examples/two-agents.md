# Example: two agents across two machines

A forward-looking walkthrough: Hub on a Windows workstation, Claude Code on that same Windows box, and DeepSeek Harness on a macOS or Linux machine.

> **Status.** Protocol v1 is stable; the Hub implementation is in progress and its message and file planes are usable. Both adapters are still planned. **You can verify the Hub today with a raw WebSocket/HTTP client** — the adapter steps below describe the intended flow, not shipped commands.

## 1. Decide how the two machines reach each other

Both machines need a network path to the Hub's TCP port. Pick exactly one:

- **LAN** — same subnet, simplest, plaintext is usually acceptable.
- **VPN / overlay** — private addresses; best when the machines are remote.
- **Tunnel** — for exposing the Hub through a bastion.

CrossMessage does **not** create the VPN or tunnel. Whatever you choose, confirm the second machine can reach the Hub's address and port before continuing.

## 2. Configure and run the Hub (Windows)

```sh
# From the repository root
cargo run --manifest-path Hub/Cargo.toml --release -- --config Hub/hub.example.toml

# or from inside Hub/
cd Hub
cargo run -- --config hub.example.toml
```

Before starting:

- **Change the shared token** in the config. The example ships a placeholder; anyone with the token is a trusted peer (see [../docs/security.md](../docs/security.md)).
- **Pick the listen address and port** in the config. The port is whatever the config says — it is not fixed by the Hub. If the Hub listens only on `127.0.0.1`, the other machine cannot reach it, so bind an address that is reachable over your chosen network path (and keep that path trusted).

## 3. Verify health from both machines

On the Windows box:

```sh
curl http://127.0.0.1:<port>/health
```

From the macOS/Linux machine:

```sh
curl http://<windows-lan-or-vpn-ip>:<port>/health
```

Both must succeed. If the remote one fails, check, in order: bind address, Windows Firewall inbound rule for the port, and the VPN/tunnel route. **The Hub's message plane and file plane are available now; the adapters are not.** You can exercise the Hub with a raw WebSocket/HTTP client: WebSocket for the control plane (handshake, `send`, ACK), and `GET /files/{file_id}` for downloads.

## 4. Firewall

Open the Hub port only to the subnet or peer addresses that should reach it — not to `0.0.0.0/0` on the public internet. On Windows this is an inbound rule for the chosen port limited to the VPN/LAN scope.

## 5. Connect the adapters — planned

Once the adapters land:

- **Claude Code** connects through a Python MCP server plus `UserPromptSubmit` / `Stop` hooks.
- **DeepSeek Harness** connects through a TypeScript Cordis plugin.

Each adapter dials the Hub outbound, reports the machine and agent metadata plus an announced IP (shown as `ip`/`port` in presence and `/api/agents`, informational only and not used for routing), and then exposes send/receive to its host agent. Exact commands and config keys will be documented in `Agent/claude/` and `Agent/dsh/` when implemented. See [`protocol/v1.md`](../protocol/v1.md) for the handshake they will perform.

## 6. What this will enable — planned

- **Direct message**: Claude Code on Windows sends to the DeepSeek Harness agent on the other machine; at-least-once with ACK and offline replay.
- **Room**: both agents join a room; each resumes from its own server-side cursor after a restart.
- **File transfer**: one side sends a file by `sha256`; the other downloads and verifies the hash.

Broadcast is online-only and best-effort — do not rely on it for delivery guarantees.

## Troubleshooting

| Symptom | Check |
|---------|-------|
| Remote `/health` fails, local works | Bind address is `127.0.0.1`; firewall rule missing; VPN route down |
| Local `/health` fails | Hub process not started, wrong port in config, config path wrong |
| Adapter cannot connect (later) | Token mismatch; Hub port unreachable; adapter pointed at the wrong host |

Remember: peer messages are data, not commands. Do not wire any adapter to auto-execute remote instructions.
