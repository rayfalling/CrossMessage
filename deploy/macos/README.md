# macOS deployment samples

These samples run `cm-hub` and `cm-proxy` as launchd daemons. Both binaries are
built on macOS; this repository does not ship prebuilt macOS binaries.

## 1. Build on macOS

Install the Xcode command line tools, then:

```sh
bash deploy/build-macos.sh
```

Output:

```text
dist/macos-arm64/          # or macos-x86_64
├── bin/cm-hub
├── bin/cmctl
├── bin/cm-proxy
├── hub.toml.example
├── cm-proxy.toml.example
├── com.crossmessage.hub.plist
├── com.crossmessage.proxy.plist
└── SHA256SUMS

dist/crossmessage-macos-arm64.tar.gz
```

The script does not code-sign or notarize the binaries. If you distribute them
outside your own machines, sign and notarize them with your Apple developer
identity.

## 2. Layout

| Path | Purpose |
| --- | --- |
| `/usr/local/opt/crossmessage/bin/` | binaries |
| `/usr/local/etc/crossmessage/hub.toml` | Hub config (0600) |
| `/usr/local/etc/crossmessage/proxy.toml` | proxy config (0600) |
| `/usr/local/var/crossmessage/hub/` | Hub data and state |
| `/usr/local/var/crossmessage/proxy/` | proxy launch records |
| `/usr/local/var/crossmessage/jobs/` | example workspace root |
| `/usr/local/var/log/crossmessage/` | service and child logs |

Apple Silicon Homebrew uses `/opt/homebrew` instead of `/usr/local`. If you
prefer that prefix, replace the paths in both the plists and the configs
consistently.

## 3. Service account

Create a dedicated, non-login user:

```sh
sudo sysadminctl -addUser crossmessage -fullName "CrossMessage Service" \
  -home /usr/local/var/crossmessage -shell /usr/bin/false
# Disable password login (the account is only for launchd):
sudo dscl . -passwd /Users/crossmessage '*'
```

The user's primary group is `staff` on macOS. Keep the config files 0600 and
the data/log directories owned by `crossmessage`.

## 4. Install

```sh
sudo install -d -m 0755 /usr/local/opt/crossmessage/bin
sudo install -m 0755 dist/macos-arm64/bin/cm-hub \
  dist/macos-arm64/bin/cmctl dist/macos-arm64/bin/cm-proxy \
  /usr/local/opt/crossmessage/bin/

sudo install -d -m 0750 -o crossmessage /usr/local/var/crossmessage \
  /usr/local/var/crossmessage/hub /usr/local/var/crossmessage/proxy \
  /usr/local/var/crossmessage/jobs /usr/local/var/log/crossmessage

sudo install -d -m 0755 /usr/local/etc/crossmessage
sudo install -m 0600 -o crossmessage deploy/macos/hub.toml.example \
  /usr/local/etc/crossmessage/hub.toml
sudo install -m 0600 -o crossmessage deploy/macos/cm-proxy.toml.example \
  /usr/local/etc/crossmessage/proxy.toml
```

Edit both configs: replace the pepper/token placeholders, set the Hub URL and
machine code, and point harness paths at the actual `claude`, `dsh`, and `uv`
installations. The proxy refuses a group/other-readable config.

Install the LaunchDaemons:

```sh
sudo install -m 0644 -o root -g wheel \
  deploy/macos/com.crossmessage.hub.plist \
  deploy/macos/com.crossmessage.proxy.plist \
  /Library/LaunchDaemons/

sudo launchctl bootstrap system /Library/LaunchDaemons/com.crossmessage.hub.plist
sudo launchctl enable system/com.crossmessage.hub
sudo launchctl kickstart -k system/com.crossmessage.hub

sudo launchctl bootstrap system /Library/LaunchDaemons/com.crossmessage.proxy.plist
sudo launchctl enable system/com.crossmessage.proxy
sudo launchctl kickstart -k system/com.crossmessage.proxy
```

Inspect status and logs:

```sh
sudo launchctl print system/com.crossmessage.hub
sudo launchctl print system/com.crossmessage.proxy
tail -f /usr/local/var/log/crossmessage/hub.err.log
tail -f /usr/local/var/log/crossmessage/proxy.err.log
```

## 5. Bootstrap tokens

```sh
sudo -u crossmessage /usr/local/opt/crossmessage/bin/cmctl \
  --config /usr/local/etc/crossmessage/hub.toml token issue --role leader
sudo -u crossmessage /usr/local/opt/crossmessage/bin/cmctl \
  --config /usr/local/etc/crossmessage/hub.toml proxy issue <hex-machine-code> --name <name>
```

Put the printed `cmp_...` token in `/usr/local/etc/crossmessage/proxy.toml`,
then restart the proxy:

```sh
sudo launchctl kickstart -k system/com.crossmessage.proxy
```

## 6. Upgrade / rollback

```sh
sudo launchctl bootout system/com.crossmessage.proxy
sudo launchctl bootout system/com.crossmessage.hub
sudo install -m 0755 <new>/cm-hub /usr/local/opt/crossmessage/bin/cm-hub
sudo install -m 0755 <new>/cm-proxy /usr/local/opt/crossmessage/bin/cm-proxy
sudo install -m 0755 <new>/cmctl /usr/local/opt/crossmessage/bin/cmctl
sudo launchctl bootstrap system /Library/LaunchDaemons/com.crossmessage.hub.plist
sudo launchctl bootstrap system /Library/LaunchDaemons/com.crossmessage.proxy.plist
```

Keep the previous binaries and configs until the new version is verified.
`/usr/local/var/crossmessage/` holds persistent data and state.

## 7. Security notes

- The Hub does not implement TLS. Run it on a trusted LAN/VPN or behind a TLS
  terminator; do not expose the plaintext listener to the internet.
- Launchd runs the daemons as `crossmessage`; configs hold the pepper and tokens
  and must remain 0600.
- `cm-proxy` launches operator-configured harness programs directly. Give the
  service account access only to the required workspace roots and harness
  installs.
- launchd stops the job's process group on stop; created sessions do not
  survive a proxy stop. If you need them to survive, set `AbandonProcessGroup`
  to true and accept the orphan-process trade-off.
- Headless Claude Code on macOS may not be able to use an interactive Keychain
  login. Configure a headless credential (for example a dedicated API key in
  the service environment or a separate Claude config under `HOME`) and keep it
  out of the repository.
- Set `PATH` in the plist explicitly. launchd does not inherit your shell PATH,
  so `claude`, `dsh`, and `uv` must be found through the plist PATH or by
  absolute path.
