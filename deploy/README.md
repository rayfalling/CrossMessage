# Deployment samples

These files are **samples**, not a package manager. They show a supported
manual layout for running the Hub and `cm-proxy` as long-lived services.

```
deploy/
├── build-linux.sh              # build Linux x86_64 binaries + dist tarball
├── linux/
│   ├── cm-hub.service          # systemd unit
│   ├── cm-proxy.service        # systemd unit
│   ├── crossmessage.sysusers   # service account definition
│   ├── hub.toml.example
│   └── cm-proxy.toml.example
├── macos/
│   ├── build-macos.sh          # build macOS binaries + dist tarball
│   ├── com.crossmessage.hub.plist
│   ├── com.crossmessage.proxy.plist
│   ├── hub.toml.example
│   ├── cm-proxy.toml.example
│   └── README.md
└── windows/
    ├── README.md
    ├── winsw/                  # Hub + proxy WinSW wrappers
    └── config/                 # Windows path examples
```

Both the Hub and `cm-proxy` have service samples on every platform: systemd
(`cm-hub.service`, `cm-proxy.service`), launchd (`com.crossmessage.hub.plist`,
`com.crossmessage.proxy.plist`), and WinSW (`cm-hub-service.xml`,
`cm-proxy-service.xml`).

## Build Linux binaries

Run on Linux or inside WSL (the script refuses other hosts):

```sh
bash deploy/build-linux.sh
```

The script builds:

- `cm-hub` from `Hub/`
- `cmctl` from `Cli/`
- `cm-proxy` from `Agent/proxy/`

Output (ignored by Git):

```text
dist/linux-x86_64/
├── bin/cm-hub
├── bin/cmctl
├── bin/cm-proxy
├── hub.toml.example
├── cm-proxy.toml.example
├── cm-hub.service
├── cm-proxy.service
├── crossmessage.sysusers
└── SHA256SUMS

dist/crossmessage-linux-x86_64.tar.gz
```

The binaries are dynamically linked against the build host's glibc. The
current Linux build produced:

| Binary | Minimum glibc |
| --- | --- |
| `cm-hub` | 2.34 |
| `cmctl` | 2.34 |
| `cm-proxy` | 2.39 |

Rebuild on an older distribution (or add a musl target) if the target host is
older than these. Check any build with:

```sh
for f in dist/linux-x86_64/bin/cm-hub dist/linux-x86_64/bin/cm-proxy \
  dist/linux-x86_64/bin/cmctl; do
  printf '%s: ' "$f"
  objdump -T "$f" | grep -o 'GLIBC_[0-9.]*' | sort -Vu | tail -1
done
```

## Build macOS binaries

macOS binaries must be built on macOS (no cross-compilation in this repo):

```sh
bash deploy/macos/build-macos.sh
```

Output: `dist/macos-<arch>/` with `cm-hub`, `cmctl`, `cm-proxy`, launchd
plists, config examples, and a tarball. See
[`macos/README.md`](macos/README.md) for installation and signing notes.

## Install on Linux

The samples assume:

| Path | Purpose |
| --- | --- |
| `/opt/crossmessage/bin/` | binaries |
| `/etc/crossmessage/hub.toml` | Hub config (0600, owned by service user) |
| `/etc/crossmessage/proxy.toml` | proxy config (0600, owned by service user) |
| `/var/lib/crossmessage/hub/` | Hub data and state |
| `/var/lib/crossmessage/proxy/` | proxy launch records |
| `/var/log/crossmessage/proxy/` | child stdout/stderr logs |
| `/srv/jobs/` | example workspace root for created sessions |

```sh
sudo install -d -m 0755 /opt/crossmessage/bin
sudo install -m 0755 dist/linux-x86_64/bin/cm-hub \
  dist/linux-x86_64/bin/cmctl dist/linux-x86_64/bin/cm-proxy \
  /opt/crossmessage/bin/

# service account
sudo cp deploy/linux/crossmessage.sysusers /etc/sysusers.d/crossmessage.conf
sudo systemd-sysusers

sudo install -d -m 0750 -o crossmessage -g crossmessage \
  /var/lib/crossmessage /var/lib/crossmessage/hub /var/lib/crossmessage/proxy \
  /var/log/crossmessage /var/log/crossmessage/proxy /srv/jobs

sudo install -m 0600 -o crossmessage -g crossmessage \
  deploy/linux/hub.toml.example /etc/crossmessage/hub.toml
sudo install -m 0600 -o crossmessage -g crossmessage \
  deploy/linux/cm-proxy.toml.example /etc/crossmessage/proxy.toml

sudo install -m 0644 deploy/linux/cm-hub.service /etc/systemd/system/
sudo install -m 0644 deploy/linux/cm-proxy.service /etc/systemd/system/
sudo systemctl daemon-reload
```

Edit both configs first. Replace the pepper and token placeholders, and set the
Hub URL, machine, proxy token, harness paths, and `default_cwd`. The proxy
refuses a config that is group/other-readable.

Bootstrap credential mode:

```sh
sudo systemctl enable --now cm-hub
sudo -u crossmessage /opt/crossmessage/bin/cmctl \
  --config /etc/crossmessage/hub.toml token issue --role leader
sudo -u crossmessage /opt/crossmessage/bin/cmctl \
  --config /etc/crossmessage/hub.toml proxy issue <hex-machine-code> --name <name>
# put the printed cmp_... token in /etc/crossmessage/proxy.toml, then:
sudo systemctl enable --now cm-proxy
```

`cmctl` is loopback-only; run it on the Hub machine. For `shared` trust, set
`trust = "shared"` and a global `token` instead of issuing role tokens.

## Windows services

See [`windows/README.md`](windows/README.md). WinSW XML samples and
install/uninstall scripts are under `deploy/windows/`.

## Security notes

- The Hub does not implement TLS. Put it on a trusted LAN/VPN or behind a TLS
  terminator; never expose the plaintext listener to the internet.
- Config files contain the pepper, role tokens, or proxy token. Keep them 0600
  (Unix) or ACL-restricted to the service account (Windows).
- `cm-proxy` executes operator-configured harness programs directly, without a
  shell. Treat its config as privileged. Do not run it as root/LocalSystem when
  a dedicated service account is sufficient.
- The `ProtectHome`/`ReadWritePaths` settings in the systemd units are examples.
  Add every workspace root the proxy may launch into; otherwise created
  sessions will fail to write.
- `KillMode=control-group` on `cm-proxy` stops child sessions when the service
  stops. Remove it if you want children to survive a proxy restart, and accept
  the orphan-process trade-off.
