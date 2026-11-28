# Local Flagsmith Stack (Phase 0 Setup)

Pinned local self-hosted Flagsmith stack for **RetryGuard** (Toggle Wars Track 01).

## Pinned Components & Ports

- **Compose file:** `flagsmith/docker-compose.yml`
- **Flagsmith image:** `docker.flagsmith.com/flagsmith/flagsmith:2.295.2`
- **PostgreSQL image:** `postgres:15.5-alpine`
- **Flagsmith CLI:** `v2.0.0` (`/home/user/.local/bin/flagsmith`)
- **Port allocation:**
  - `localhost:8000` — Flagsmith API (`http://localhost:8000/api/v1/`), Dashboard UI (`http://localhost:8000`), and embedded PostgreSQL Experimentation Events URL (`http://localhost:8000/api/`)
  - `localhost:8001` — Flagsmith Task Processor (`flagsmith-task-processor`)
  - `localhost:8010` — Reserved for RetryGuard Gateway App (Phase 2)
  - `localhost:8011` — Reserved for RetryGuard Upstream Service (Phase 2)

## Repeatable Setup

1. Install Flagsmith CLI v2 (if not installed):
   ```bash
   curl -fsSL https://get.flagsmith.com | sh -s -- --no-modify-path
   flagsmith --version
   ```
2. Start Flagsmith, run migrations, bootstrap `RetryGuard` org / `retryguard` project / `Development` + `Production` environments, connect both built-in PostgreSQL warehouses (`flagsmith_database`), and write mode-600 credentials to `flagsmith/flagsmith.env`:
   ```bash
   ./scripts/setup_flagsmith.sh
   ```
3. Load CLI credentials into your shell when running `flagsmith` commands:
   ```bash
   set -a && source flagsmith/flagsmith.env && set +a
   flagsmith auth status
   flagsmith project list
   ```

## Recovery & Reset Commands

- **Check service health & migrations:**
  ```bash
  docker compose -f flagsmith/docker-compose.yml ps -a
  curl -fsS http://localhost:8000/health/liveness/
  ```
- **Stop containers (preserves database volume & environments):**
  ```bash
  docker compose -f flagsmith/docker-compose.yml down
  ```
- **Full clean reset (wipes database volume, environments, and events; re-run `./scripts/setup_flagsmith.sh` afterwards and remove stale `flagsmith/flagsmith.env` first):**
  ```bash
  docker compose -f flagsmith/docker-compose.yml down -v
  rm -f flagsmith/flagsmith.env
  ./scripts/setup_flagsmith.sh
  ```
