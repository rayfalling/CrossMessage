# Installs the CrossMessage Hub and cm-proxy as WinSW-wrapped Windows services.
# Run from an elevated PowerShell prompt.
#
# Prerequisites:
#   - cm-hub.exe and cm-proxy.exe already in $InstallDir\bin
#   - hub.toml and proxy.toml already in $DataDir
#   - WinSW v3 x64 downloaded and passed via -WinSwPath
#
# This script does not configure a service account. See README.md for using a
# dedicated account and ACLs instead of LocalSystem.

[CmdletBinding()]
param(
    [string]$InstallDir = 'C:\Program Files\CrossMessage',
    [string]$DataDir = 'C:\ProgramData\CrossMessage',
    [string]$WinSwPath = (Join-Path $PSScriptRoot 'WinSW-x64.exe'),
    [switch]$Start
)

$ErrorActionPreference = 'Stop'

$principal = New-Object Security.Principal.WindowsPrincipal(
    [Security.Principal.WindowsIdentity]::GetCurrent()
)
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Run this script from an elevated PowerShell prompt.'
}
if (-not (Test-Path -LiteralPath $WinSwPath)) {
    throw "WinSW not found: $WinSwPath"
}

$binDir = Join-Path $InstallDir 'bin'
foreach ($file in @('cm-hub.exe', 'cm-proxy.exe')) {
    $path = Join-Path $binDir $file
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Missing binary: $path"
    }
}
foreach ($file in @('hub.toml', 'proxy.toml')) {
    $path = Join-Path $DataDir $file
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Missing config: $path"
    }
}

foreach ($dir in @(
    $binDir,
    $DataDir,
    (Join-Path $DataDir 'logs\hub'),
    (Join-Path $DataDir 'logs\proxy'),
    (Join-Path $DataDir 'home')
)) {
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
}

function Install-CrossMessageService {
    param(
        [Parameter(Mandatory)] [string]$WrapperName,
        [Parameter(Mandatory)] [string]$XmlName
    )

    $wrapper = Join-Path $binDir "$WrapperName.exe"
    $xmlSource = Join-Path $PSScriptRoot $XmlName
    $xmlTarget = Join-Path $binDir $XmlName
    if (-not (Test-Path -LiteralPath $xmlSource)) {
        throw "Missing WinSW XML: $xmlSource"
    }

    Copy-Item -LiteralPath $WinSwPath -Destination $wrapper -Force
    Copy-Item -LiteralPath $xmlSource -Destination $xmlTarget -Force

    # Make the install idempotent: stop and remove an existing wrapper first.
    if (Test-Path -LiteralPath $wrapper) {
        & $wrapper stop 2>$null
        & $wrapper uninstall 2>$null
    }

    & $wrapper install
    if ($LASTEXITCODE -ne 0) {
        throw "WinSW install failed for $WrapperName (exit $LASTEXITCODE)"
    }
    Write-Host "installed $WrapperName"
    if ($Start) {
        & $wrapper start
        if ($LASTEXITCODE -ne 0) {
            throw "WinSW start failed for $WrapperName (exit $LASTEXITCODE)"
        }
        Write-Host "started $WrapperName"
    }
}

Install-CrossMessageService -WrapperName 'cm-hub-service' -XmlName 'cm-hub-service.xml'
Install-CrossMessageService -WrapperName 'cm-proxy-service' -XmlName 'cm-proxy-service.xml'

Write-Host ''
Write-Host 'Installed services: crossmessage-hub, crossmessage-proxy'
Write-Host 'Review the service account and ACLs in deploy/windows/README.md before exposing the Hub.'
