#!/usr/bin/env bash
# ============================================================================
# init.sh —— 链路初始化（文档第 8 节要求 6：初始化脚本）
# 步骤：创建 Kafka Topic -> 初始化 Doris 库表 -> 初始化 Iceberg 湖仓表
#       -> 注册 Doris Iceberg Catalog（凭据经 envsubst 从环境变量注入）
# 幂等：所有操作可重复执行。
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && source .env

echo "==> 1/4 创建 Kafka Topic"
# 显式建 topic（虽然 broker 允许自动创建，但分区数需要控制并行度上限）
docker exec lakehouse-kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic ods.orders         --partitions 4 --replication-factor 1
docker exec lakehouse-kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic dwd.order_detail   --partitions 4 --replication-factor 1

echo "==> 2/4 初始化 Doris 库表（sql/doris/01_doris_tables.sql）"
# Doris FE 兼容 MySQL 协议；等待 FE ready 后执行
for i in $(seq 1 30); do
  if docker exec lakehouse-doris mysql -h127.0.0.1 -P9030 -u"${DORIS_USERNAME:-root}" -e "SELECT 1" >/dev/null 2>&1; then
    break
  fi
  echo "  等待 Doris FE 就绪 ... (${i}/30)"
  sleep 10
done
docker exec -i lakehouse-doris mysql -h127.0.0.1 -P9030 -u"${DORIS_USERNAME:-root}" \
  < sql/doris/01_doris_tables.sql

echo "==> 3/4 初始化 Iceberg 湖仓表"
# 需要本地 Python 环境（见 batch/README.md）；未安装时给出提示不阻断
LAKEHOUSE_INITED=false
if command -v spark-submit >/dev/null && python3 -c "import pyspark" >/dev/null 2>&1; then
  export ICEBERG_CATALOG_URI="jdbc:postgresql://localhost:5432/${ICEBERG_CATALOG_DB:-iceberg}"
  export ICEBERG_CATALOG_USER="${ICEBERG_CATALOG_USER:-iceberg}"
  export ICEBERG_CATALOG_PASSWORD="${ICEBERG_CATALOG_PASSWORD}"
  export ICEBERG_WAREHOUSE="${ICEBERG_WAREHOUSE:-s3://lakehouse/warehouse}"
  export ICEBERG_S3_ENDPOINT="${ICEBERG_S3_ENDPOINT:-http://localhost:9000}"
  spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 \
    batch/spark-jobs/init_lakehouse.py
  LAKEHOUSE_INITED=true
else
  echo "  [跳过] 未检测到 spark-submit/pyspark，稍后按 batch/README.md 手动执行 init_lakehouse.py"
fi

echo "==> 4/4 注册 Doris Iceberg Catalog 并同步离线结果（sql/doris/02_sync_from_iceberg.sql）"
# 该脚本为模板：${ENV_VAR} 占位符经 envsubst 渲染，凭据不落文件（文档第 7 节）。
# Doris 运行在容器网络内，Catalog 地址须用服务名而非 localhost。
if ! $LAKEHOUSE_INITED; then
  echo "  [跳过] Iceberg 湖仓表未初始化，02 脚本的同步语句会失败；完成第 3 步后重跑本脚本"
elif ! command -v envsubst >/dev/null; then
  echo "  [跳过] 未安装 envsubst（macOS: brew install gettext），请渲染后手工执行 02 脚本"
else
  ICEBERG_CATALOG_URI="jdbc:postgresql://postgres:5432/${ICEBERG_CATALOG_DB:-iceberg}" \
  ICEBERG_CATALOG_USER="${ICEBERG_CATALOG_USER:-iceberg}" \
  ICEBERG_WAREHOUSE="${ICEBERG_WAREHOUSE:-s3://lakehouse/warehouse}" \
  ICEBERG_S3_ENDPOINT="${ICEBERG_S3_ENDPOINT:-http://minio:9000}" \
  envsubst '${ICEBERG_CATALOG_URI} ${ICEBERG_CATALOG_USER} ${ICEBERG_CATALOG_PASSWORD} ${ICEBERG_WAREHOUSE} ${ICEBERG_S3_ENDPOINT} ${MINIO_ACCESS_KEY} ${MINIO_SECRET_KEY}' \
    < sql/doris/02_sync_from_iceberg.sql \
  | docker exec -i lakehouse-doris mysql -h127.0.0.1 -P9030 -u"${DORIS_USERNAME:-root}"
fi

echo "==> 初始化完成。下一步: make submit-all 提交实时作业"
