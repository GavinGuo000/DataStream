#!/usr/bin/env bash
# ============================================================================
# health-check.sh —— 组件健康检查（文档第 8 节要求 3）
# 逐项探测依赖服务，全部就绪退出码 0，否则列出未就绪项并退出非 0。
# ============================================================================
set -uo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && source .env

FAIL=0

check() {
  local name="$1"; shift
  if "$@" >/dev/null 2>&1; then
    echo "  [OK]   ${name}"
  else
    echo "  [FAIL] ${name}"
    FAIL=1
  fi
}

echo "==> 基础设施健康检查"

# MySQL：3306 可连通
check "mysql (3306)"        bash -c 'exec 3<>/dev/tcp/localhost/3306'
# Kafka：通过容器内客户端列出 topic
check "kafka (9092)"        docker exec lakehouse-kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
# Flink Web UI
check "flink-jobmanager (8081)" curl -sf http://localhost:8081/overview
# MinIO S3 API
check "minio (9000)"        curl -sf http://localhost:9000/minio/health/live
# PostgreSQL（Iceberg Catalog）
check "postgres (5432)"     docker exec lakehouse-postgres pg_isready -U "${ICEBERG_CATALOG_USER:-iceberg}"
# Doris FE（MySQL 协议）
check "doris (9030)"        docker exec lakehouse-doris mysql -h127.0.0.1 -P9030 -u"${DORIS_USERNAME:-root}" -e "SHOW FRONTENDS\G"

if [ "$FAIL" -ne 0 ]; then
  echo "==> 存在未就绪组件，请稍后重试（首次启动 Doris 需要数分钟）"
  exit 1
fi
echo "==> 全部就绪"
