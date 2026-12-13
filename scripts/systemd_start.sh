#!/usr/bin/env bash
# Idempotent oneshot start for semantica.service (systemd).
# Brings the product stack via devenv, then blocks until:
#   GET :8070/health  +  Engine/Status :50751 project=semantica
# so unit "active" means peer-ready, not merely process launch.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PATH="/usr/local/bin:/usr/bin:/bin:${HOME}/.nix-profile/bin:${PATH:-}"

info() { echo "semantica.service: $*"; }

health_ok() {
  curl -sf --max-time 2 http://127.0.0.1:8070/health 2>/dev/null \
    | grep -q '"status"'
}

# Federation accept: gRPC server reflection required (signals-protocol).
status_ok() {
  local out
  out=$(grpcurl -plaintext -max-time 3 127.0.0.1:50751 \
    zndx.engine.v1.Engine/Status 2>/dev/null) || return 1
  echo "$out" | grep -q '"project"[[:space:]]*:[[:space:]]*"semantica"'
}

if health_ok && status_ok; then
  info "already READY (HTTP + Engine/Status) — skip up"
  exit 0
fi

info "starting product stack (devenv up -d)"
# Full user environment: devenv is not on the bare systemd PATH.
if ! /bin/bash -lc "cd \"$ROOT\" && export PATH=\"/usr/local/bin:\$PATH\" && devenv up -d"; then
  info "up reported failure — will still poll (stack may already be live)"
fi

# Warehouse FDW install and the explorer build can lag the first probe.
for i in $(seq 1 180); do
  if health_ok && status_ok; then
    info "HTTP :8070 + Engine/Status :50751 ready (iter=$i)"
    exit 0
  fi
  sleep 5
done

info "timed out waiting for :8070/health + :50751 Status" >&2
exit 1
