# Enterprise Lakehouse Platform（第一期 MVP）

企业级现代数据仓库平台，按 `代码生成.md` 的设计文档实现第一期最小可运行链路：

```
MySQL → Flink CDC → Kafka → Flink SQL → Iceberg(湖仓) + Doris(OLAP) → Spark 离线统计
```

业务案例：电商订单分析（订单量、销售额、地区/商品/用户排行、实时 vs 离线对账）。

## 快速开始

```bash
cp .env.example .env            # 1. 修改口令等参数
make infra-up                   # 2. 启动 MySQL/Kafka/Flink/MinIO/PG/Doris/监控
make jars                       # 3. 下载 Flink 连接器 jar（版本矩阵见 docs/architecture/overview.md）
make build                      # 4. 编译 Java 作业（含单元测试）
make init                       # 5. 创建 Topic、Doris 库表、Iceberg 湖表
make submit-all                 # 6. 按链路顺序提交三个 Flink 作业
# 7. 灌入种子订单，观察全链路
docker compose -f infrastructure/docker/docker-compose.yml exec -T mysql \
  mysql -uroot -p"$MYSQL_ROOT_PASSWORD" shop < sql/mysql/02_seed_data.sql
# 8. 验收查询（7 项指标 + 实时/离线对账）
mysql -h127.0.0.1 -P9030 -uroot analytics < sql/doris/03_acceptance_queries.sql
```

一键脚本：`bash scripts/deploy.sh`（上述 2~7 全部自动执行）。

## 离线与治理

```bash
make spark-daily DATE=2026-01-05   # Spark 每日汇总（需本地 Spark 3.5 + pyspark，见 batch/README.md）
make spark-backfill START=... END=...  # 历史补数（分区幂等）
make quality-check                 # 数据质量规则校验（governance/data-quality/rules.yml）
```

## 目录结构（第一期实际交付，未实现模块不建空目录）

```
├── pom.xml                  Maven 父工程（版本唯一事实来源）
├── common/                  配置加载 / 数据契约
├── ingestion/mysql-cdc/     Flink CDC 采集作业（DataStream API）
├── streaming/               Flink SQL 作业：dwd（清洗双写 Iceberg+Kafka）、dws（窗口聚合→Doris）
├── batch/spark-jobs/        PySpark：维度同步、日汇总、排行、补数、湖初始化
├── lakehouse/table-maintenance/  Iceberg 小文件合并/快照过期/孤儿清理
├── serving/                 Doris 数据服务说明（SQL 在 sql/doris/）
├── governance/data-quality/ 配置化质量检查
├── sql/                     mysql / iceberg / doris 全部 DDL 与验收 SQL
├── config/                  application-{dev,test,prod}.yml + logback
├── infrastructure/docker/   Compose 环境 + Flink/Prometheus/Grafana 配置
├── scripts/                 start/stop/init/health-check/deploy/submit/jars
└── docs/architecture/       架构总览与数据流转设计
```

## 关键设计约定

- **配置化**：所有连接参数在 `config/application-{env}.yml`，密钥经 `.env` 环境变量注入，代码零硬编码；
- **幂等重放**：Iceberg 主键 upsert + Doris Unique Key + 动态分区覆盖，任何作业/任务可重跑；
- **一致性如实声明**：at-least-once + 落库去重 = 最终一致，不虚报端到端 Exactly-Once（见 docs/architecture/data-flow.md）；
- **SQL 即作业**：Flink 业务逻辑全部在 `src/main/resources/sql/*.sql`，Java 只做装配。

## 后续版本路线（文档第四节）

V1.1 DolphinScheduler 调度 → V1.2 元数据/血缘/安全 → V2.0 Lakehouse 深化 →
V2.1 机器学习（ml-platform）→ V3.0 AI 数据平台（ai-platform）。
