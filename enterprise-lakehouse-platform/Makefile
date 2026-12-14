# ============================================================================
# 统一入口（文档 13 节交付物：启动/停止/健康检查命令）
# 常用：make infra-up -> make init -> make build -> make submit-all
# ============================================================================
SHELL := /bin/bash
COMPOSE := docker compose -f infrastructure/docker/docker-compose.yml --env-file .env

.PHONY: help infra-up infra-down infra-reset init health build test \
        submit-cdc submit-dwd submit-dws submit-all \
        spark-daily spark-rank spark-backfill quality-check jars

help: ## 列出所有目标
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk '{printf "  %-16s %s\n", $$1, $$3}'

# ---------------- 基础设施 ----------------
infra-up: ## 启动 Docker 开发环境（MySQL/Kafka/Flink/MinIO/Postgres/Doris）
	@test -f .env || (echo "缺少 .env，请先: cp .env.example .env" && exit 1)
	$(COMPOSE) up -d
	@bash scripts/health-check.sh

infra-down: ## 停止并清理 Docker 环境（保留数据卷）
	$(COMPOSE) down

infra-reset: ## 停止并删除数据卷（彻底重置，慎用）
	$(COMPOSE) down -v

jars: ## 下载 Flink 作业运行所需连接器 jar 到 infrastructure/docker/flink/usrlib
	bash scripts/download-flink-jars.sh

# ---------------- 初始化 ----------------
init: ## 初始化 Kafka Topic、MinIO bucket、Doris 库表
	bash scripts/init.sh

health: ## 检查各组件健康状态
	bash scripts/health-check.sh

# ---------------- Java 构建 ----------------
build: ## 编译全部 Java 模块并打包（跳过测试用: mvn -DskipTests package）
	mvn -q clean package

test: ## 运行单元测试
	mvn -q test

# ---------------- 提交 Flink 作业 ----------------
submit-cdc: ## 提交 MySQL CDC -> Kafka 采集作业
	bash scripts/submit-job.sh com.enterprise.lakehouse.ingestion.cdc.MySqlCdcToKafkaJob ingestion/mysql-cdc

submit-dwd: ## 提交实时明细作业 Kafka -> Iceberg(dwd)
	bash scripts/submit-job.sh com.enterprise.lakehouse.streaming.dwd.OrderDwdJob streaming/streaming-dwd

submit-dws: ## 提交实时汇总作业 Kafka -> Doris(窗口聚合)
	bash scripts/submit-job.sh com.enterprise.lakehouse.streaming.dws.OrderWindowAggJob streaming/streaming-dws

submit-all: submit-cdc submit-dwd submit-dws ## 按链路顺序提交全部实时作业

# ---------------- Spark 离线任务 ----------------
spark-daily: ## 每日销售汇总（可传 DATE=yyyy-MM-dd 指定业务日期）
	python batch/spark-jobs/daily_sales.py --date $(DATE)

spark-rank: ## 用户消费排行 / 商品销量排行 / 地区销售额
	python batch/spark-jobs/user_spending_rank.py --date $(DATE)
	python batch/spark-jobs/product_top.py --date $(DATE)
	python batch/spark-jobs/region_sales.py --date $(DATE)

spark-backfill: ## 历史重算：START=2026-01-01 END=2026-01-31
	python batch/spark-jobs/backfill.py --start $(START) --end $(END)

# ---------------- 数据质量 ----------------
quality-check: ## 运行配置化数据质量规则
	python governance/data-quality/run_quality_checks.py
