#!/usr/bin/env bash
# Build requirements.txt inside the same image the Dockerfile uses, so the lock holds the
# LINUX dependencies (uvloop, httptools, ...) whatever machine you run this on
# (a lock made on Windows/macOS silently drops them). Needs Docker and internet.
set -euo pipefail
cd "$(dirname "$0")/.."
docker run --rm -v "$PWD":/app -w /app python:3.12.7-slim-bookworm bash scripts/lock.sh
