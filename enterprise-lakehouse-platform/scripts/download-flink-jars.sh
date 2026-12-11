#!/usr/bin/env bash
# ============================================================================
# download-flink-jars.sh —— 下载 Flink 作业运行所需连接器 jar
# 全部来自 Maven Central，版本与父 POM 锁定矩阵一致（文档 2.1：版本兼容先行核对）。
# 目标目录 infrastructure/docker/flink/usrlib 已挂载进 JM/TM 容器。
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."

DEST=infrastructure/docker/flink/usrlib
mkdir -p "${DEST}"
BASE=https://repo1.maven.org/maven2

# 版本必须与父 POM / application-*.yml 保持一致
download() {
  local path="$1" file
  file=$(basename "${path}")
  if [ -s "${DEST}/${file}" ]; then
    echo "  [skip] ${file} 已存在"
    return
  fi
  echo "  [get ] ${file}"
  curl -fsSL --retry 3 -o "${DEST}/${file}" "${BASE}/${path}"
}

echo "==> 下载连接器 jar 到 ${DEST}"

# Kafka 连接器（含 SQL 工厂，供 'connector'='kafka' 使用）
download org/apache/flink/flink-connector-kafka/3.1.0-1.18/flink-connector-kafka-3.1.0-1.18.jar
# MySQL CDC SQL 连接器（fat jar，兼容 Flink 1.18）
download org/apache/flink/flink-sql-connector-mysql-cdc/3.1.1/flink-sql-connector-mysql-cdc-3.1.1.jar
# Iceberg Flink 运行时（Catalog + Sink，fat jar）
download org/apache/iceberg/iceberg-flink-runtime-1.18/1.5.2/iceberg-flink-runtime-1.18-1.5.2.jar
# Iceberg AWS S3 FileIO 依赖（写 MinIO/S3 必需）
download org/apache/iceberg/iceberg-aws-bundle/1.5.2/iceberg-aws-bundle-1.5.2.jar
# Doris Flink 连接器（'connector'='doris'）
download org/apache/doris/flink-doris-connector-1.18/24.0.1/flink-doris-connector-1.18-24.0.1.jar
# Flink S3 文件系统插件（Checkpoint 写 s3:// 需要）
download org/apache/flink/flink-s3-fs-hadoop/1.18.1/flink-s3-fs-hadoop-1.18.1.jar
# PostgreSQL JDBC（Iceberg JDBC Catalog 元数据访问）
download org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar

echo "==> 完成。重启 Flink 容器使 jar 生效: docker compose restart flink-jobmanager flink-taskmanager"
