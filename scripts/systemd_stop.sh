#!/usr/bin/env bash
# Stop helper for semantica.service (systemd).
# Peer-scoped: this checkout's devenv processes only.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PATH="/usr/local/bin:/usr/bin:/bin:${HOME}/.nix-profile/bin:${PATH:-}"

echo "semantica.service: stopping product stack"
/bin/bash -lc "cd \"$ROOT\" && export PATH=\"/usr/local/bin:\$PATH\" && devenv processes down" || true
