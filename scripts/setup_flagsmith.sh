#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "[1/4] Starting pinned Flagsmith Docker Compose stack..."
docker compose -f "${ROOT_DIR}/flagsmith/docker-compose.yml" up -d

echo "[2/4] Waiting for liveness & bootstrapping RetryGuard project + warehouses..."
python3 "${ROOT_DIR}/scripts/bootstrap_flagsmith.py"

echo "[3/4] Verifying compose containers and migrations..."
docker compose -f "${ROOT_DIR}/flagsmith/docker-compose.yml" ps -a

echo "[4/4] Verifying Flagsmith CLI v2 authentication..."
set -a
# shellcheck source=/dev/null
source "${ROOT_DIR}/flagsmith/flagsmith.env"
set +a

flagsmith --version
flagsmith auth status
flagsmith project list

echo "Flagsmith local setup verified at http://localhost:8000"
