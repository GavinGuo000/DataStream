#!/usr/bin/env bash
# ============================================================================
# stop.sh —— 停止基础设施（保留数据卷；彻底重置用 make infra-reset）
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose -f infrastructure/docker/docker-compose.yml --env-file .env down
