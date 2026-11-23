# Security

CrossMessage is a coordination bus for AI coding agents, not a security boundary between mutually distrusting parties. This document states the threat model and the controls the Hub applies.

## Trust model

All clients share **one token**. The Hub compares the presented token against the configured value in constant time to avoid timing side channels. There are no per-agent credentials, no roles, and no isolation between agents that hold the token: anyone with the token is a fully trusted peer. Rotate it if it leaks, and keep it out of logs and shell history.

Because a shared token authenticates *access* but not *identity or intent*, two agents on the bus are trusted to be who they claim only to the extent you trust everyone holding the token.

**An address is not a credential.** Any client holding the shared token can perform a `hello` claiming another agent's address and then receive that agent's inbox. v1 relies on a trusted network plus the shared token; per-address credentials are left for a later protocol version.

## TLS posture

The Hub **does not implement TLS itself**; its listener serves plaintext TCP. If any hop between an agent and the Hub crosses an untrusted network, put a TLS terminator in front of the Hub — a reverse proxy (e.g. one terminating HTTPS/WSS) or an encrypted tunnel — and point agents at that. On a trusted LAN or an existing private overlay (VPN), plaintext may be acceptable, but choose deliberately.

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
- Do not add "auto-approve messages from peer X" shortcuts: a compromised or misconfigured peer then becomes remote code execution.

## Log redaction

- Tokens are **never logged**. Log the connection/agent id, never the credential.
- Handshake logs record the negotiation result and peer metadata, not the token bytes.
- If a debug path must show a secret, show only a fixed marker such as `token=***`, never a prefix/suffix that narrows a brute-force search.

## Operational checklist

- [ ] Replace the placeholder token in the Hub config before first use.
- [ ] Keep the Hub on a trusted network, or behind a TLS terminator.
- [ ] Restrict who can reach the Hub port (firewall / security group).
- [ ] Treat agent configs containing the token as secrets (not committed; see `.gitignore`).
- [ ] Do not treat an announced address as proof of identity.
- [ ] Keep the files root on a directory you control; do not rely on symlink protection (not implemented).
- [ ] Review adapter permission handling before enabling any auto-execution-like feature — and do not enable one.
