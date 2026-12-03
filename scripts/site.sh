#!/usr/bin/env bash
# Build docs/guide as an mdBook website into tmp/site/.
#
# Usage: scripts/site.sh [build|serve] [extra mdbook args]
# Deps: nix (the flake dev shell provides mdbook).
set -euo pipefail
cd "$(dirname "$0")/.."
cmd=${1:-build}
shift || true
nix develop --command mdbook "$cmd" site "$@"
