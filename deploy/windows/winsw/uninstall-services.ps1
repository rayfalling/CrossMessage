# Stops and uninstalls the CrossMessage Windows services.
# Run from an elevated PowerShell prompt.

[CmdletBinding()]
param(
    [string]$InstallDir = 'C:\Program Files\CrossMessage'
)

$ErrorActionPreference = 'Stop'

$principal = New-Object Security.Principal.WindowsPrincipal(
    [Security.Principal.WindowsIdentity]::GetCurrent()
)
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Run this script from an elevated PowerShell prompt.'
}

$binDir = Join-Path $InstallDir 'bin'
foreach ($name in @('cm-proxy-service', 'cm-hub-service')) {
    $wrapper = Join-Path $binDir "$name.exe"
    if (Test-Path -LiteralPath $wrapper) {
        & $wrapper stop 2>$null
        & $wrapper uninstall 2>$null
        Write-Host "removed $name"
    } else {
        Write-Warning "wrapper not found: $wrapper"
    }
}

Write-Host 'Services removed. Binaries and configuration were left in place.'
