#!/usr/bin/env bash
# ============================================================================
# deploy.sh —— 一键部署第一期全链路（文档 14 节验收流程）
# 顺序：起基础设施 -> 下载连接器 -> 构建 -> 初始化 -> 提交作业 -> 灌种子数据
# 每步幂等，可重复执行。
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."

echo "########## 1. 启动基础设施 ##########"
bash scripts/start.sh

echo "########## 2. 下载 Flink 连接器 jar ##########"
bash scripts/download-flink-jars.sh
docker compose -f infrastructure/docker/docker-compose.yml restart flink-jobmanager flink-taskmanager
sleep 10

echo "########## 3. 构建 Java 作业（含单元测试） ##########"
mvn -q clean package

echo "########## 4. 初始化 Topic / Doris / Iceberg ##########"
bash scripts/init.sh

echo "########## 5. 提交实时作业（CDC -> DWD -> DWS） ##########"
bash scripts/submit-job.sh com.enterprise.lakehouse.ingestion.cdc.MySqlCdcToKafkaJob ingestion/mysql-cdc
sleep 20   # 给 CDC 全量快照一点时间
bash scripts/submit-job.sh com.enterprise.lakehouse.streaming.dwd.OrderDwdJob streaming/streaming-dwd
bash scripts/submit-job.sh com.enterprise.lakehouse.streaming.dws.OrderWindowAggJob streaming/streaming-dws

echo "########## 6. 灌入验收种子数据（触发全链路流转） ##########"
docker compose -f infrastructure/docker/docker-compose.yml exec -T mysql \
  mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" shop < sql/mysql/02_seed_data.sql

echo ""
echo "==> 部署完成。验证入口："
echo "    Flink UI   http://localhost:8081"
echo "    Doris 查询 mysql -h127.0.0.1 -P9030 -uroot analytics < sql/doris/03_acceptance_queries.sql"
echo "    离线任务   make spark-daily DATE=$(date -v-1d +%F 2>/dev/null || date -d yesterday +%F)"
echo "    质量检查   make quality-check"
