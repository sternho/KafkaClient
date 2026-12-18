# Builds the frontend and kafkaclient.exe on Windows.
# Requires Go (https://go.dev/dl/) and Node.js (https://nodejs.org/).
# Usage: powershell -ExecutionPolicy Bypass -File build.ps1
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$version = (git describe --tags --always --dirty 2>$null)
if (-not $version) { $version = 'dev' }

Push-Location frontend
npm ci
npm run build
Pop-Location
New-Item -ItemType File -Force web/dist/.gitkeep | Out-Null

New-Item -ItemType Directory -Force dist | Out-Null
$env:CGO_ENABLED = '0'
go build -trimpath -ldflags "-s -w -X main.version=$version" -o dist/kafkaclient.exe .
Write-Host "Built dist/kafkaclient.exe"
