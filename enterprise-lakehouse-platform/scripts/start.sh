#!/usr/bin/env bash
# ============================================================================
# start.sh —— 启动基础设施（文档第 8 节要求 1）
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
  echo "缺少 .env，请先执行: cp .env.example .env 并修改口令"
  exit 1
fi

echo "==> 启动 Docker 基础设施 ..."
docker compose -f infrastructure/docker/docker-compose.yml --env-file .env up -d

echo "==> 等待服务就绪 ..."
bash scripts/health-check.sh
