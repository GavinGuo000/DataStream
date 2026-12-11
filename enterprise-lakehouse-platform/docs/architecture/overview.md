# 架构总览（第一期 MVP）

## 定位

企业级现代数据仓库平台（Lakehouse），Lambda 混合架构：
实时链路（Flink）提供秒级近似指标，离线链路（Spark）提供 T+1 精确口径，
两路在同一业务指标上可对账。

## 组件拓扑

```
                ┌──────────── 采集层 ────────────┐
                │  MySQL shop (binlog)           │
                │      │ Flink CDC (MySqlSource) │
                │      ▼                         │
                │  Kafka ods.orders              │
                └──────┬─────────────────────────┘
                       │
        ┌──────────────┼ 实时计算层 (Flink SQL)
        ▼              ▼
  streaming-dwd   （同一作业双写）
        │
        ├────────────► Iceberg dwd.dwd_order_detail   ← 湖仓存储层 (MinIO + JDBC Catalog)
        │                     │
        │                     │ 离线计算层 (Spark)
        │                     ▼
        │              dws_order_daily / ads_*  ──► Doris ads 报表（联邦+导入）
        ▼
  streaming-dws ────► Doris dws_order_minute / dwd_order_rt   ← 数据服务层 (OLAP)

  治理：governance/data-quality（规则化校验 Doris 落库数据）
  监控：Prometheus + Grafana
```

## 模块清单（第一期实际交付）

| 模块 | 形态 | 职责 |
| --- | --- | --- |
| `common/common-core` | Java | 配置加载、SQL 模板 |
| `common/common-model` | Java | 数据契约 |
| `ingestion/mysql-cdc` | Flink DataStream 作业 | MySQL → Kafka |
| `streaming/streaming-common` | Java 库 | 作业引导框架 |
| `streaming/streaming-dwd` | Flink SQL 作业 | Kafka → Iceberg + Kafka |
| `streaming/streaming-dws` | Flink SQL 作业 | Kafka → Doris 窗口聚合 |
| `batch/spark-jobs` | PySpark | 维度同步、日汇总、排行、补数、湖初始化 |
| `lakehouse/table-maintenance` | PySpark | 小文件合并、快照过期、孤儿清理 |
| `sql/` | SQL | MySQL/Iceberg/Doris 全部 DDL 与验收查询 |
| `governance/data-quality` | Python | 配置化质量检查 |
| `infrastructure/docker` | Compose | 本地环境（8 个服务） |

## 未纳入第一期的文档规划项

postgres/oracle CDC、kafka-connect、datax、streaming-ads/feature、
DolphinScheduler、ml-platform、ai-platform、Kubernetes 部署 —— 均为 V1.1+ 范围，
按文档要求不创建空模块。

## 版本兼容矩阵（选型依据，勿随意改动）

| 组件 | 版本 | 约束 |
| --- | --- | --- |
| Java | 11 | Flink 1.18 LTS |
| Flink | 1.18.1 | — |
| Flink CDC | 3.1.1 | 官方支持 Flink 1.17/1.18 |
| flink-connector-kafka | 3.1.0-1.18 | 后缀与 Flink 主次版本一致 |
| Iceberg | 1.5.2 | 有 iceberg-flink-runtime-1.18 / spark-runtime-3.5 |
| Spark | 3.5.1 | 与 Iceberg runtime 3.5_2.12 匹配 |
| Doris | 2.1.x | flink-doris-connector-1.18:24.0.1 |
