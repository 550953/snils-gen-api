#!/usr/bin/env bash
# Build requirements.txt (all dependencies, transitive too, pinned with sha256 hashes).
# Needs internet. Run with the same Python minor version as the Dockerfile (3.12), on
# Linux: markers such as sys_platform != "win32" are resolved for the machine it runs on.
# On Windows/macOS use scripts/lock-docker.sh instead.
set -euo pipefail
cd "$(dirname "$0")/.."

python3 - <<'PY'
import sys
if sys.version_info[:2] != (3, 12):
    sys.exit(f"Python 3.12 expected (Dockerfile uses 3.12), found {sys.version.split()[0]}")
PY

# pip is pinned like in the Dockerfile: pip-tools 7.4.1 breaks on the newest pip (internal API)
python3 -m pip install --quiet "pip==24.3.1" "pip-tools==7.4.1"
python3 -m piptools compile \
    --generate-hashes \
    --allow-unsafe \
    --strip-extras \
    --output-file requirements.txt \
    requirements.in

echo "requirements.txt written: $(grep -c -- '--hash=sha256:' requirements.txt) hashes. Review the diff and commit it."
