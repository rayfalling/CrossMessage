# Windows deployment samples

These samples run `cm-hub` and `cm-proxy` as Windows services. The recommended
wrapper is [WinSW](https://github.com/winsw/winsw/releases) v3 (x64); a
dependency-free `sc.exe` approach is also described below.

## 1. Build

From the repository root in PowerShell:

```powershell
cargo build --release --manifest-path Hub/Cargo.toml
cargo build --release --manifest-path Cli/Cargo.toml
cargo build --release --manifest-path Agent/proxy/Cargo.toml
```

Binaries:

```text
Hub\target\release\cm-hub.exe
Cli\target\release\cmctl.exe
Agent\proxy\target\release\cm-proxy.exe
```

## 2. Layout

```text
C:\Program Files\CrossMessage\
└── bin\
    ├── cm-hub.exe
    ├── cmctl.exe
    ├── cm-proxy.exe
    ├── cm-hub-service.exe       # WinSW renamed
    ├── cm-hub-service.xml
    ├── cm-proxy-service.exe     # WinSW renamed
    └── cm-proxy-service.xml

C:\ProgramData\CrossMessage\
├── hub.toml                     # secrets; ACL to service account
├── proxy.toml                   # secrets; ACL to service account
├── home\                        # HOME/USERPROFILE for launched harnesses
├── hub\
│   ├── data\
│   └── state\
├── proxy\
│   ├── state\
│   └── logs\                    # child stdout/stderr
└── logs\
    ├── hub\                     # WinSW wrapper logs
    └── proxy\
```

Create the directories:

```powershell
$bin = 'C:\Program Files\CrossMessage\bin'
$data = 'C:\ProgramData\CrossMessage'
New-Item -ItemType Directory -Force `
  "$bin", "$data", "$data\home", "$data\hub\data", "$data\hub\state", `
  "$data\proxy\state", "$data\proxy\logs", "$data\logs\hub", "$data\logs\proxy"
```

Copy binaries and configs:

```powershell
Copy-Item Hub\target\release\cm-hub.exe "$bin\"
Copy-Item Cli\target\release\cmctl.exe "$bin\"
Copy-Item Agent\proxy\target\release\cm-proxy.exe "$bin\"
Copy-Item deploy\windows\config\hub.toml.example "$data\hub.toml"
Copy-Item deploy\windows\config\proxy.toml.example "$data\proxy.toml"
```

Edit both configs. Replace the pepper, proxy token, machine code, harness
paths, `default_cwd`, and any `C:\Users\crossmessage` placeholders.

## 3. Service account and ACLs

Running both services as `LocalSystem` is convenient but broad. Prefer a
dedicated local account:

```powershell
$pw = Read-Host -AsSecureString 'Password for .\crossmessage'
New-LocalUser -Name crossmessage -Password $pw -PasswordNeverExpires
# "Log on as a service" right:
secedit /export /cfg $env:TEMP\secpol.cfg
# Add SeServiceLogonRight for the account via secpol.msc, or:
#   ntrights +r SeServiceLogonRight -u crossmessage
```

Grant only the required paths:

```powershell
icacls 'C:\ProgramData\CrossMessage' /inheritance:r /grant:r `
  'crossmessage:(OI)(CI)F' 'Administrators:(OI)(CI)F' 'SYSTEM:(OI)(CI)F'
icacls 'C:\Jobs' /grant:r 'crossmessage:(OI)(CI)MF'
icacls 'C:\ProgramData\CrossMessage\hub.toml' /inheritance:r /grant:r `
  'crossmessage:F' 'Administrators:F'
icacls 'C:\ProgramData\CrossMessage\proxy.toml' /inheritance:r /grant:r `
  'crossmessage:F' 'Administrators:F'
```

If the proxy must launch harnesses installed under another user's profile,
grant read/execute to that install directory, or install the harness under
`C:\Program Files` / `C:\ProgramData\CrossMessage`.

After installing the services, point them at the account:

```powershell
sc.exe config crossmessage-hub obj= ".\crossmessage" password= "<password>"
sc.exe config crossmessage-proxy obj= ".\crossmessage" password= "<password>"
Restart-Service crossmessage-hub, crossmessage-proxy
```

Do not commit real passwords to the XML files. Prefer configuring the account
after installation, as above.

## 4. Install with WinSW

1. Download `WinSW-x64.exe` from the WinSW releases page and place it in
   `deploy\windows\winsw\WinSW-x64.exe` (the scripts expect it there by
   default).
2. Run from an elevated PowerShell prompt:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\deploy\windows\winsw\install-services.ps1 -Start
```

The script copies WinSW as `cm-hub-service.exe` / `cm-proxy-service.exe`,
copies the matching XML next to each wrapper, and installs both services.
Uninstall:

```powershell
.\deploy\windows\winsw\uninstall-services.ps1
```

Logs are written by WinSW to `C:\ProgramData\CrossMessage\logs\hub` and
`...\logs\proxy`. Child harness output is written by `cm-proxy` under
`C:\ProgramData\CrossMessage\proxy\logs`.

## 5. Minimal alternative: sc.exe

If you do not want a wrapper, register the executables directly:

```powershell
$bin = 'C:\Program Files\CrossMessage\bin'
$data = 'C:\ProgramData\CrossMessage'

sc.exe create crossmessage-hub binPath= "\"$bin\cm-hub.exe\" --config \"$data\hub.toml\"" start= auto
sc.exe description crossmessage-hub "CrossMessage Hub"
sc.exe failure crossmessage-hub reset= 86400 actions= restart/5000/restart/10000/restart/30000

sc.exe create crossmessage-proxy binPath= "\"$bin\cm-proxy.exe\" --config \"$data\proxy.toml\"" start= auto
sc.exe description crossmessage-proxy "CrossMessage machine proxy"
sc.exe failure crossmessage-proxy reset= 86400 actions= restart/10000/restart/30000/restart/60000

sc.exe start crossmessage-hub
sc.exe start crossmessage-proxy
```

`sc.exe` does not manage working directories or log rotation. The configs use
absolute paths, so this is acceptable, but WinSW is recommended for production.

## 6. Firewall

Only the Hub needs an inbound rule:

```powershell
New-NetFirewallRule -DisplayName 'CrossMessage Hub' -Direction Inbound `
  -Protocol TCP -LocalPort 8787 -Action Allow -Profile Private,Domain
```

Do not expose the Hub to the public internet without a TLS terminator; the Hub
does not implement TLS.

## 7. Upgrade / rollback

```powershell
Stop-Service crossmessage-proxy, crossmessage-hub
Copy-Item <new>\cm-hub.exe   'C:\Program Files\CrossMessage\bin\' -Force
Copy-Item <new>\cm-proxy.exe 'C:\Program Files\CrossMessage\bin\' -Force
Copy-Item <new>\cmctl.exe    'C:\Program Files\CrossMessage\bin\' -Force
Start-Service crossmessage-hub, crossmessage-proxy
```

Keep the previous binaries and a copy of the configs until the new version is
verified. The Hub persists `data\` and `state\`; the proxy persists
`proxy\state\`.

## 8. Bootstrap tokens

Start the Hub, then run `cmctl` on the Hub machine (loopback only):

```powershell
& 'C:\Program Files\CrossMessage\bin\cmctl.exe' `
  --config 'C:\ProgramData\CrossMessage\hub.toml' token issue --role leader
& 'C:\Program Files\CrossMessage\bin\cmctl.exe' `
  --config 'C:\ProgramData\CrossMessage\hub.toml' proxy issue <hex-machine-code> --name <name>
```

Put the printed `cmp_...` token into `proxy.toml`, then restart `cm-proxy`.
