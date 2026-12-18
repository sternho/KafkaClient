#!/usr/bin/env bash
# Builds the frontend and a Windows executable into dist/.
# Usage: ./build.sh [version]
set -euo pipefail
cd "$(dirname "$0")"
VERSION="${1:-$(git describe --tags --always --dirty 2>/dev/null || echo dev)}"

(cd frontend && npm ci && npm run build)
touch web/dist/.gitkeep

mkdir -p dist
for ARCH in amd64 arm64; do
  echo "Building windows/$ARCH"
  CGO_ENABLED=0 GOOS=windows GOARCH=$ARCH go build -trimpath \
    -ldflags "-s -w -X main.version=$VERSION" \
    -o "dist/kafkaclient-windows-$ARCH.exe" .
done
ls -lh dist
