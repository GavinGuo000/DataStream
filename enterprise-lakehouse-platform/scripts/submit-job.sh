#!/usr/bin/env bash
# ============================================================================
# submit-job.sh —— 提交 Flink 作业到 Docker 集群（文档第 12 节要求 7）
# 用法: scripts/submit-job.sh <主类全名> <模块目录>
# 示例: scripts/submit-job.sh com.enterprise.lakehouse.streaming.dwd.OrderDwdJob streaming/streaming-dwd
#
# 原理：把 shade 后的作业 jar 复制进 JobManager 容器，再用容器内 flink CLI 提交。
# 配置注入：-D 系统属性透传给作业（PlatformConfig 最高优先级），
#           本地调试可用 -Dkafka.bootstrap-servers=localhost:9094 覆盖容器内地址。
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && source .env

MAIN_CLASS="${1:?用法: submit-job.sh <主类> <模块目录>}"
MODULE_DIR="${2:?缺少模块目录参数}"
ENV_NAME="${PLATFORM_ENV:-dev}"

# 找到 shade 产物（排除 original-* 前置 jar）
JAR=$(ls "${MODULE_DIR}"/target/*.jar 2>/dev/null | grep -v original | head -1 || true)
if [ -z "${JAR}" ]; then
  echo "未找到 ${MODULE_DIR}/target/*.jar，请先执行: make build"
  exit 1
fi

JOB_NAME=$(basename "${JAR}" .jar)
echo "==> 上传 ${JAR} 到 JobManager"
docker compose -f infrastructure/docker/docker-compose.yml cp "${JAR}" flink-jobmanager:"/opt/flink/job/${JOB_NAME}"

echo "==> 提交作业: ${MAIN_CLASS}"
# PLATFORM_ENV 以环境变量注入 TM，决定作业加载哪份 application-{env}.yml
docker compose -f infrastructure/docker/docker-compose.yml exec -T flink-jobmanager \
  env PLATFORM_ENV="${ENV_NAME}" \
  flink run -d \
    -c "${MAIN_CLASS}" \
    "/opt/flink/job/${JOB_NAME}"

echo "==> 已提交。Web UI: http://localhost:8081"
# 断点恢复示例（文档 4.1 功能 7）：
#   flink stop --savepointPath s3://lakehouse/flink-savepoints <jobId>
#   flink run -d -s <savepoint-path> -c <主类> <jar>
