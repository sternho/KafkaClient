# Builds dist/kafkaclient.exe (a single native Windows executable).
# Requires Rust (https://rustup.rs) with the MSVC toolchain and the
# Visual Studio Build Tools ("Desktop development with C++").
# Usage: powershell -ExecutionPolicy Bypass -File build.ps1 [version]
param([string]$Version = "")
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
if (-not $Version) { $Version = (git describe --tags --always --dirty 2>$null) }
if ($Version) { $env:KAFKACLIENT_VERSION = $Version }
cargo build --release --locked
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
New-Item -ItemType Directory -Force dist | Out-Null
Copy-Item target/release/kafkaclient.exe dist/kafkaclient.exe -Force
Write-Host "Built dist/kafkaclient.exe ($Version)"
