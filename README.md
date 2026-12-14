建议将这个项目定义为一个完整的 **企业级现代数据仓库平台（Enterprise Lakehouse Data Platform）**，采用模块化、分层设计，既能支持离线数仓、实时数仓，也能扩展机器学习和 AI。

我给你设计一套可以直接交给 Cursor、Claude Code、Codex 等 AI 编程工具使用的代码生成文档。

项目采用以下技术组合：

## **项目技术架构**

数据采集

**Flink CDC + Kafka**

实时计算

**Flink SQL + DataStream**

离线计算

**Spark SQL + PySpark**

湖仓存储

**Iceberg + Parquet + OSS**

数据分析

**Apache Doris**

任务调度

**DolphinScheduler**

数据治理

**Data Quality + Catalog**

AI 扩展

**PyTorch + MLflow**

## **平台架构图**

![Lakehouse实时湖仓平台架构图](Lakehouse实时湖仓平台架构图.png)

如上图所示，平台采用 **Lambda 混合架构 + Lakehouse** 的分层设计，核心数据流为：

1. **数据采集**：Flink CDC 监听 MySQL binlog，以 Debezium JSON 写入 Kafka ODS 主题，实现全量无锁快照与增量无缝切换；
2. **实时计算**：Flink SQL 完成 DWD 明细清洗（主键 upsert 去重）与 DWS 窗口聚合，结果同时写入 Iceberg 与 Doris；
3. **湖仓存储**：Apache Iceberg + Parquet + MinIO/OSS 作为统一存储底座，ODS/DIM/DWD/DWS/ADS 五层建模，Flink 实时写入、Spark 离线直读，数据零搬迁；
4. **离线计算**：Spark SQL + PySpark 读取 Iceberg 历史数据，完成维度同步、每日汇总、排行分析与历史补数，结果回写 Iceberg 并同步 Doris；
5. **数据分析**：Doris 承载高频 OLAP 查询与 BI 报表，并通过 Iceberg Catalog 联邦查询湖内历史全量；
6. **调度与治理**：DolphinScheduler 编排离线任务依赖，数据质量规则配置化校验，ERROR 级失败自动阻断下游链路；
7. **基础设施**：Docker Compose 一键拉起全部组件，Prometheus + Grafana 统一监控。

三条贯穿全链路的设计原则：**全链路幂等**（任意环节重放安全）、**配置驱动**（密钥仅存环境变量，切换环境不改代码）、**流批对账**（实时近似口径与离线精确口径可互相核验）。

# **一、项目整体结构**

项目名称：

`enterprise-lakehouse-platform`

采用 Monorepo 结构，将实时计算、离线计算、数据存储、数据治理、机器学习等模块统一管理。

## **1.1 完整目录结构**

下面是建议的项目目录：

```

enterprise-lakehouse-platform/
│
├── README.md
├── pom.xml
├── .gitignore
├── .env.example
├── Makefile
│
├── docs/                          # 项目文档
│   ├── architecture/              # 架构设计
│   │   ├── overview.md
│   │   ├── data-flow.md
│   │   ├── realtime-architecture.md
│   │   └── lakehouse-architecture.md
│   ├── design/                    # 详细设计
│   │   ├── database-design.md
│   │   ├── topic-design.md
│   │   ├── table-design.md
│   │   └── interface-design.md
│   ├── deployment/                # 部署文档
│   └── development/               # 开发规范
│
├── infrastructure/                # 基础设施
│   ├── docker/
│   │   ├── docker-compose.yml
│   │   ├── kafka/
│   │   ├── flink/
│   │   ├── spark/
│   │   ├── doris/
│   │   ├── minio/
│   │   └── postgres/
│   ├── kubernetes/
│   │   ├── kafka/
│   │   ├── flink/
│   │   ├── spark/
│   │   ├── doris/
│   │   └── iceberg/
│   └── monitoring/
│       ├── prometheus/
│       └── grafana/
│
├── common/                        # 公共模块
│   ├── common-core/
│   ├── common-config/
│   ├── common-model/
│   ├── common-utils/
│   ├── common-schema/
│   └── common-test/
│
├── ingestion/                     # 数据采集层
│   ├── flink-cdc/
│   │   ├── mysql-cdc/
│   │   ├── postgres-cdc/
│   │   └── oracle-cdc/
│   ├── kafka-connect/
│   ├── datax/
│   └── log-collector/
│
├── streaming/                     # 实时计算层
│   ├── streaming-common/
│   ├── streaming-etl/
│   ├── streaming-dwd/
│   ├── streaming-dws/
│   ├── streaming-ads/
│   ├── streaming-feature/
│   └── streaming-jobs/
│
├── batch/                         # 离线计算层
│   ├── batch-common/
│   ├── spark-etl/
│   ├── spark-dwd/
│   ├── spark-dws/
│   ├── spark-ads/
│   ├── spark-feature/
│   └── spark-jobs/
│
├── lakehouse/                     # 湖仓管理层
│   ├── iceberg-catalog/
│   ├── iceberg-common/
│   ├── iceberg-ods/
│   ├── iceberg-dwd/
│   ├── iceberg-dws/
│   ├── iceberg-ads/
│   └── table-maintenance/
│
├── serving/                       # 数据服务层
│   ├── doris/
│   │   ├── ddl/
│   │   ├── dml/
│   │   ├── views/
│   │   └── materialized-views/
│   ├── redis/
│   └── query-service/
│
├── warehouse/                     # 数据仓库建模
│   ├── ods/
│   ├── dim/
│   ├── dwd/
│   ├── dws/
│   ├── ads/
│   └── metadata/
│
├── governance/                    # 数据治理
│   ├── metadata/
│   ├── data-quality/
│   ├── data-lineage/
│   ├── data-security/
│   ├── data-dictionary/
│   └── data-audit/
│
├── scheduler/                     # 任务调度
│   ├── dolphinscheduler/
│   ├── workflows/
│   └── scripts/
│
├── ml-platform/                   # 机器学习平台
│   ├── feature-engineering/
│   ├── datasets/
│   ├── training/
│   ├── evaluation/
│   ├── inference/
│   └── mlflow/
│
├── ai-platform/                   # AI 扩展
│   ├── rag/
│   ├── agent/
│   ├── knowledge-graph/
│   └── model-service/
│
├── sql/                           # SQL 脚本
│   ├── ods/
│   ├── dim/
│   ├── dwd/
│   ├── dws/
│   ├── ads/
│   └── doris/
│
├── config/                        # 环境配置
│   ├── application-dev.yml
│   ├── application-test.yml
│   ├── application-prod.yml
│   └── logback.xml
│
├── scripts/                       # 工具脚本
│   ├── start.sh
│   ├── stop.sh
│   ├── init.sh
│   ├── health-check.sh
│   └── deploy.sh
│
└── tests/                         # 测试
    ├── integration/
    ├── e2e/
    ├── performance/
    └── data-quality/

```

注意：这是完整目标目录，不代表第一期就要把所有模块实现。尤其是 Oracle CDC、AI Agent、HBase 等，应根据实际业务逐步增加。

# **二、核心模块设计**

## **2.1 数据采集模块 ingestion**

主要负责将业务数据库和外部数据接入数据平台。

| 子模块           | 技术           | 功能               |
| ------------- | ------------ | ---------------- |
| mysql-cdc     | Flink CDC    | 监听 MySQL Binlog  |
| postgres-cdc  | Flink CDC    | 监听 PostgreSQL 变更 |
| oracle-cdc    | Flink CDC    | 监听 Oracle 变更     |
| kafka-connect | Kafka        | 数据接入和传输          |
| datax         | DataX        | 离线数据同步           |
| log-collector | Kafka / 日志采集 | 日志接入             |

核心代码示例：

```

/**
 * MySQL CDC 数据采集示例
 *
 * 读取 MySQL 订单表的变更数据
 * 生产环境应补充 Checkpoint、状态恢复、
 * Schema 变更处理和 Kafka Sink 配置。
 */
public class MySqlCdcJob {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();

        env.enableCheckpointing(30000);

        MySqlSource<String> source =
            MySqlSource.<String>builder()
                .hostname("localhost")
                .port(3306)
                .databaseList("shop")
                .tableList("shop.orders")
                .username("root")
                .password("password")
                .deserializer(
                    new JsonDebeziumDeserializationSchema()
                )
                .build();

        DataStream<String> stream =
            env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "mysql-cdc-source"
            );

        stream.print();

        env.execute("mysql-cdc-job");
    }
}

```

这里的示例展示 CDC 的基本入口，正式实现还需要配置 Kafka Sink、Checkpoint 持久化、容错和敏感配置管理。

## **2.2 实时计算模块 streaming**

采用 Flink Java + Flink SQL。

模块职责：

| 模块                | 功能        |
| ----------------- | --------- |
| streaming-etl     | 实时数据清洗    |
| streaming-dwd     | 实时明细数据处理  |
| streaming-dws     | 实时数据聚合    |
| streaming-ads     | 实时业务指标    |
| streaming-feature | 实时机器学习特征  |
| streaming-jobs    | 任务入口和部署管理 |

示例：实时统计订单金额。

```

-- Kafka 订单数据源
CREATE TABLE kafka_orders (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(18, 2),
    order_time TIMESTAMP(3),
    WATERMARK FOR order_time
        AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'order-stream-group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 按分钟统计订单金额
SELECT
    window_start,
    window_end,
    COUNT(*) AS order_count,
    SUM(amount) AS total_amount
FROM TABLE(
    TUMBLE(
        TABLE kafka_orders,
        DESCRIPTOR(order_time),
        INTERVAL '1' MINUTE
    )
)
GROUP BY window_start, window_end;

```

## **2.3 离线计算模块 batch**

采用 Spark SQL + PySpark。

| 模块            | 主要职责       |
| ------------- | ---------- |
| spark-etl     | 离线数据清洗     |
| spark-dwd     | 离线明细建模     |
| spark-dws     | 离线数据汇总     |
| spark-ads     | 业务应用数据生成   |
| spark-feature | 机器学习特征加工   |
| spark-jobs    | Spark 任务入口 |

示例：使用 Spark 统计每日销售额。

```
from pyspark.sql import SparkSessionfrom pyspark.sql.functions import (    col,    sum,    count,    to_date)spark = (    SparkSession.builder    .appName("DailySalesAggregation")    .getOrCreate())# 读取 Iceberg DWD 订单明细表orders = spark.table(    "lakehouse.dwd.dwd_order_detail")# 每日销售额统计result = (    orders    .withColumn(        "order_date",        to_date(col("order_time"))    )    .groupBy("order_date")    .agg(        sum("amount").alias("total_sales"),        count("order_id").alias("order_count")    ))# 写入 Iceberg DWS 表(
```

正式任务还应增加日期分区过滤、空数据处理、重跑策略和指标校验。

## **2.4 湖仓管理模块 lakehouse**

使用 Apache Iceberg。

负责：

- Catalog 管理。
- 数据表创建。
- 数据版本管理。
- Schema Evolution。
- Time Travel。
- 快照管理。
- 数据文件合并。
- 历史数据清理。

建议统一使用 Parquet 作为主要列式文件格式。

表命名规范：

| 分层  | 表名示例                   |
| --- | ---------------------- |
| ODS | ods_order              |
| DIM | dim_user               |
| DWD | dwd_order_detail       |
| DWS | dws_user_order_summary |
| ADS | ads_daily_sales        |

建议采用以下命名约定：

```
catalog.database.table

lakehouse.ods.ods_order
lakehouse.dim.dim_user
lakehouse.dwd.dwd_order_detail
lakehouse.dws.dws_user_order_summary
lakehouse.ads.ads_daily_sales
```

Catalog 的具体实现通过配置抽象，不要在业务代码中写死某一种实现。

## **2.5 数据服务模块 serving**

以 Doris 为核心，负责：

- 实时数据查询。
- 聚合数据查询。
- BI 报表。
- 物化视图。
- 多维分析。
- 数据服务 API。

建议 Doris 主要存储高频分析所需的数据，不要直接将所有原始历史数据无差别复制进去。

## **2.6 数据治理模块 governance**

主要功能：

1. 数据质量检测。
2. 数据完整性校验。
3. 数据重复检查。
4. 数据血缘追踪。
5. 元数据管理。
6. 数据字典。
7. 数据权限控制。
8. 数据审计。

例如：

```

-- 数据质量检测：检查订单金额异常

SELECT COUNT(*) AS invalid_count
FROM lakehouse.dwd.dwd_order_detail
WHERE amount IS NULL
   OR amount < 0;

```

## **2.7 机器学习模块 ml-platform**

考虑到未来需要支持机器学习，建议从项目初期预留接口。

| 子模块                 | 功能      | 技术                   |
| ------------------- | ------- | -------------------- |
| feature-engineering | 特征工程    | Spark、Pandas         |
| datasets            | 训练数据集   | Iceberg              |
| training            | 模型训练    | Scikit-learn、PyTorch |
| evaluation          | 模型评估    | AUC、F1、RMSE          |
| inference           | 模型推理    | FastAPI              |
| mlflow              | 实验和模型管理 | MLflow               |

典型流程：

```
Iceberg 历史数据
       |
       v
Spark 特征工程
       |
       v
训练数据集
       |
       v
PyTorch / Scikit-learn
       |
       v
模型训练与评估
       |
       v
MLflow 模型注册
       |
       v
FastAPI 模型服务
       |
       v
Flink 实时调用模型
```

# **三、项目代码生成文档（可直接交给 AI 编程工具）**

下面是最重要的部分。我将项目目标、架构约束、代码规范、模块开发顺序和验收标准整理成一份完整的开发说明书。

# Enterprise Lakehouse Platform

## 企业级现代数据仓库平台代码生成文档

**项目名称：** Enterprise Lakehouse Platform\
**项目类型：** 企业级现代数据仓库 / 实时数仓 / 湖仓一体平台\
**架构模式：** Lambda 混合架构 + Lakehouse\
**开发模式：** Monorepo + 模块化设计

---

# 1. 项目建设目标

请开发一个通用的企业级现代数据仓库平台，支持企业业务数据采集、离线数据计算、实时数据计算、湖仓数据管理、OLAP 数据分析、数据治理和机器学习。

平台应具备以下能力：

1. 支持 MySQL 等业务数据库的数据采集。
2. 支持 Flink CDC 实时捕获数据库变更。
3. 支持 Kafka 消息传输和数据解耦。
4. 支持 Flink 实时计算。
5. 支持 Spark 离线批处理。
6. 支持 Apache Iceberg 湖仓数据管理。
7. 支持 Apache Doris OLAP 数据分析。
8. 支持 ODS、DIM、DWD、DWS、ADS 数仓分层。
9. 支持数据质量检测、元数据管理和数据血缘。
10. 支持 DolphinScheduler 任务调度。
11. 预留机器学习和 AI 数据平台扩展能力。

项目采用模块化架构，各模块职责清晰，避免代码耦合。

# 2. 技术栈要求

## 2.1 基础开发环境

- Java：采用 LTS 版本。
- Maven：多模块项目管理。
- Python：机器学习和数据处理。
- SQL：数据仓库建模与数据处理。
- Docker：本地开发环境。
- Docker Compose：基础设施编排。
- Git：版本控制。

具体依赖版本必须统一在父级 Maven POM、Python 依赖配置及 Docker 镜像配置中管理。

生成代码时应先核对 Flink、Spark、Iceberg、Doris Connector 的版本兼容性，不允许随意混用版本。

## 2.2 核心技术

| 技术               | 用途       |
| ---------------- | -------- |
| MySQL            | 业务数据库    |
| Flink CDC        | 数据库变更采集  |
| Kafka            | 消息传输     |
| Flink            | 实时计算     |
| Spark            | 离线计算     |
| Iceberg          | 湖仓表格式    |
| Parquet          | 列式存储格式   |
| MinIO / OSS      | 对象存储     |
| Doris            | OLAP 数据库 |
| Redis            | 在线缓存     |
| DolphinScheduler | 任务调度     |
| Prometheus       | 监控       |
| Grafana          | 可视化监控    |
| PyTorch          | 深度学习扩展   |
| MLflow           | 模型生命周期管理 |

# 3. 项目目录结构

采用 Monorepo 模式。

项目至少包括以下目录：

- docs：架构文档和开发文档。
- infrastructure：Docker、Kubernetes、监控配置。
- common：公共 Java 模块。
- ingestion：数据采集模块。
- streaming：Flink 实时计算模块。
- batch：Spark 离线计算模块。
- lakehouse：Iceberg 湖仓管理模块。
- warehouse：数仓建模模块。
- serving：Doris 数据服务模块。
- governance：数据治理模块。
- scheduler：任务调度模块。
- ml-platform：机器学习模块。
- ai-platform：AI 扩展模块。
- sql：统一 SQL 脚本。
- config：环境配置。
- scripts：部署及运维脚本。
- tests：单元测试、集成测试和端到端测试。

禁止将所有业务代码放入同一个模块。

每个模块应提供独立的 README，说明模块职责、启动方式、配置和依赖。

# 4. 模块详细开发要求

## 4.1 数据采集模块 ingestion

开发功能：

1. MySQL CDC 数据采集。
2. PostgreSQL CDC 数据采集。
3. Kafka 数据生产与消费。
4. 数据库表结构映射。
5. 数据格式转换。
6. 数据采集异常处理。
7. CDC 断点恢复。

技术要求：

- Flink CDC。
- Kafka。
- Java。
- JSON / Avro 等数据格式。

要求实现通用的数据采集配置，不要把数据库连接信息硬编码在代码中。

敏感信息通过环境变量或密钥管理系统注入。

## 4.2 实时计算模块 streaming

开发以下子模块：

- streaming-common
- streaming-etl
- streaming-dwd
- streaming-dws
- streaming-ads
- streaming-feature
- streaming-jobs

功能要求：

1. Kafka 数据消费。
2. 数据清洗。
3. 数据过滤。
4. 数据转换。
5. 实时聚合。
6. Event Time 处理。
7. Watermark 处理。
8. Window 窗口计算。
9. Checkpoint。
10. State 状态管理。
11. 故障恢复。
12. 数据写入 Doris。
13. 数据写入 Iceberg。

代码要求：

- 优先使用 Flink DataStream API 和 Flink SQL。
- 复杂计算逻辑应封装成独立算子。
- 数据源和数据 Sink 应采用可配置方式。
- 支持本地开发与集群部署。
- 对数据重复、迟到和乱序问题提供处理策略。

## 4.3 离线计算模块 batch

开发以下子模块：

- batch-common
- spark-etl
- spark-dwd
- spark-dws
- spark-ads
- spark-feature
- spark-jobs

功能要求：

1. 读取 Iceberg 数据。
2. 执行批量 ETL。
3. 执行数据清洗。
4. 执行维度建模。
5. 执行事实表构建。
6. 执行数据汇总。
7. 执行历史数据重算。
8. 生成机器学习训练数据。
9. 将计算结果写入 Iceberg。
10. 支持将分析结果写入 Doris。

优先使用 Spark SQL 和 PySpark。

所有批处理任务应支持指定业务日期，避免任务重跑时重复写入数据。

## 4.4 湖仓管理模块 lakehouse

使用 Apache Iceberg。

开发功能：

1. Catalog 配置。
2. 数据库管理。
3. 数据表管理。
4. 表结构管理。
5. Schema Evolution。
6. 数据快照管理。
7. Time Travel。
8. 数据分区。
9. 文件合并。
10. 快照过期清理。
11. 数据维护任务。

存储格式使用 Parquet。

对象存储使用 MinIO 作为本地开发方案，并预留 OSS、S3 等生产环境配置。

必须实现 Catalog 配置抽象，避免在业务代码中写死 Catalog 类型。

## 4.5 数据仓库建模模块 warehouse

采用五层数仓架构：

ODS、DIM、DWD、DWS、ADS。

ODS：

- 接收原始数据。
- 尽可能保留原始业务字段。
- 记录数据来源和采集时间。

DIM：

- 建立公共维度。
- 管理用户、商品、地区、时间等维度。
- 支持维度版本和历史变化管理。

DWD：

- 数据清洗。
- 数据标准化。
- 明细事实表建设。
- 统一业务口径。

DWS：

- 按业务主题汇总。
- 构建公共指标。
- 支持用户、订单、商品等主题分析。

ADS：

- 面向业务应用。
- 生成经营报表。
- 生成业务指标。
- 生成 BI 查询数据。

所有表必须提供字段说明、数据类型、主键策略、分区策略和数据更新方式。

## 4.6 数据服务模块 serving

以 Apache Doris 为核心。

开发功能：

1. Doris 数据库初始化。
2. 表结构管理。
3. 实时数据写入。
4. 批量数据导入。
5. 数据查询。
6. 物化视图。
7. 聚合分析。
8. 数据服务 API。

Doris 表结构应根据查询场景选择 Duplicate、Aggregate 或 Unique Key 模型。

不要将所有数据统一使用同一种表模型。

## 4.7 数据治理模块 governance

开发以下能力：

1. 数据字典。
2. 元数据管理。
3. 数据质量检测。
4. 数据完整性检查。
5. 数据重复检查。
6. 数据血缘。
7. 数据权限管理。
8. 敏感字段识别。
9. 数据审计。

数据质量规则应支持配置化。

例如：

- 字段非空检查。
- 主键唯一性检查。
- 金额合法性检查。
- 数据量波动检查。
- 数据延迟检查。

## 4.8 任务调度模块 scheduler

使用 DolphinScheduler。

开发功能：

1. 离线任务调度。
2. 实时任务启动和停止。
3. 任务依赖。
4. 失败重试。
5. 定时执行。
6. 补数和重跑。
7. 任务状态监控。
8. 告警通知。

实时任务与离线任务应区分管理。

## 4.9 机器学习模块 ml-platform

使用 Python、Scikit-learn、PyTorch 和 MLflow。

开发功能：

1. 从 Iceberg 读取训练数据。
2. 特征工程。
3. 数据集划分。
4. 模型训练。
5. 模型评估。
6. 模型版本管理。
7. 模型部署。
8. 模型推理。
9. Flink 实时调用模型。

机器学习模块与实时计算模块解耦。

Flink 负责实时特征计算和模型调用，不要求 Flink 承担所有模型训练任务。

# 5. 数据库与表结构规范

统一采用以下数仓命名规则：

- ods\_：原始数据表。
- dim\_：维度表。
- dwd\_：明细数据表。
- dws\_：汇总数据表。
- ads\_：应用数据表。

统一采用 snake_case 命名。

所有业务表应尽可能包含：

- 主业务标识。
- 数据创建时间。
- 数据更新时间。
- 数据来源。
- 数据采集时间。
- 数据处理批次或业务日期。

根据数据源特点决定是否保留删除标记、变更类型和 CDC 时间戳。

所有数据表必须提供建表 SQL 和字段注释。

# 6. 数据处理规范

所有数据处理任务必须具备以下能力：

1. 可重复执行。
2. 失败后可恢复。
3. 支持业务日期参数。
4. 支持数据质量检查。
5. 支持运行日志。
6. 支持异常告警。
7. 支持任务状态记录。

实时任务应明确：

- Checkpoint 周期。
- State Backend。
- 重启策略。
- 消费 Offset 策略。
- Watermark 策略。
- 数据重复处理策略。
- Sink 幂等性。

不能简单宣称系统具有端到端 Exactly Once，必须根据 Source、Checkpoint、Sink 事务支持情况验证。

# 7. 配置管理规范

不同环境使用不同配置：

- dev：本地开发环境。
- test：测试环境。
- prod：生产环境。

所有数据库、Kafka、Doris、对象存储连接参数必须配置化。

禁止在代码中硬编码：

- 数据库密码。
- Access Key。
- Secret Key。
- Token。
- 生产环境地址。

提供 .env.example，但不提交真实密钥。

# 8. Docker 开发环境

提供 Docker Compose 开发环境。

至少支持：

- MySQL。
- Kafka。
- Flink JobManager。
- Flink TaskManager。
- MinIO。
- Doris。
- PostgreSQL（Catalog 或调度服务所需时）。
- Prometheus。
- Grafana。

Spark 和 DolphinScheduler 可以作为后续扩展服务，或使用官方支持的独立部署方式。

要求：

1. 提供启动脚本。
2. 提供停止脚本。
3. 提供健康检查。
4. 提供持久化卷。
5. 提供网络配置。
6. 提供初始化 SQL。
7. 提供本地开发说明。

不要为了让 Docker Compose 文件看起来完整而使用未经验证的镜像标签或不兼容配置。

# 9. 测试要求

必须提供：

## 单元测试

- 数据转换测试。
- SQL 计算测试。
- 数据清洗测试。
- 特征处理测试。

## 集成测试

- MySQL CDC 到 Kafka。
- Kafka 到 Flink。
- Flink 到 Doris。
- Flink 到 Iceberg。
- Spark 读取 Iceberg。
- Spark 写入 Iceberg。

## 端到端测试

完成一条完整数据链路：

MySQL → Flink CDC → Kafka → Flink → Iceberg → Spark → Doris。

最终验证：

- 数据是否完整。
- 数据是否重复。
- 数据金额是否正确。
- 数据延迟是否满足要求。
- 任务失败是否能够恢复。
- 结果是否可以通过 SQL 查询。

# 10. 代码质量要求

1. 采用清晰的模块化设计。
2. 业务逻辑与基础设施代码分离。
3. 公共配置统一管理。
4. 统一异常处理。
5. 统一日志格式。
6. 关键业务代码必须有注释。
7. 重要功能必须提供单元测试。
8. 不允许大量重复代码。
9. 不允许使用伪代码冒充可运行代码。
10. 不允许创建只有类名没有实际实现的空模块。
11. 所有示例必须注明是否可直接运行。
12. 所有依赖必须真实存在且版本兼容。

# 11. AI 代码生成实施顺序

请严格按照以下顺序生成代码。

第一阶段：项目基础工程

- 创建 Monorepo。
- 创建 Maven 父工程。
- 创建公共模块。
- 创建 Python 工程。
- 创建 Docker 开发环境。
- 创建项目文档。

第二阶段：数据采集

- 创建 MySQL。
- 创建订单测试表。
- 实现 Flink CDC。
- 实现 Kafka Producer / Consumer。
- 完成数据采集测试。

第三阶段：实时计算

- 创建 Flink SQL 任务。
- 实现实时 ETL。
- 实现 DWD 明细处理。
- 实现 DWS 窗口聚合。
- 实现 Doris Sink。
- 实现 Iceberg Sink。

第四阶段：湖仓管理

- 创建 Iceberg Catalog。
- 初始化 ODS、DIM、DWD、DWS、ADS。
- 实现表结构管理。
- 实现快照管理。
- 实现历史数据查询。

第五阶段：离线计算

- 创建 Spark 工程。
- 实现 Spark SQL。
- 读取 Iceberg。
- 构建离线 DWD、DWS、ADS。
- 实现历史数据重算。
- 实现数据质量检查。

第六阶段：数据服务

- 初始化 Doris。
- 建立分析型数据表。
- 创建物化视图。
- 实现 SQL 查询示例。
- 实现数据服务接口。

第七阶段：调度与治理

- 集成 DolphinScheduler。
- 建立任务依赖。
- 实现数据质量检测。
- 实现元数据管理。
- 实现监控告警。

第八阶段：机器学习扩展

- 建立训练数据集。
- 实现特征工程。
- 实现模型训练。
- 集成 MLflow。
- 实现模型推理服务。
- 实现 Flink 模型调用。

# 12. AI 代码生成工作规则

请遵循以下开发原则：

1. 先输出完整的项目目录结构和架构说明。
2. 再建立基础工程和公共模块。
3. 每次只生成一个明确的模块或一组强相关模块。
4. 每个模块生成后提供完整文件清单。
5. 生成真实可编译、可执行的代码。
6. 提供对应配置文件和 SQL。
7. 提供启动命令和测试命令。
8. 解释代码的执行流程。
9. 检查模块之间的依赖关系。
10. 不要一次性输出大量未经验证的代码。
11. 不得擅自修改已经确定的项目架构。
12. 发现依赖版本冲突时，先解决兼容性再生成代码。

每个阶段完成后，必须执行编译、单元测试或集成测试，并给出测试结果。

如果当前阶段依赖尚未实现的模块，应提供清晰接口和 Mock 测试，但不得将 Mock 实现冒充生产实现。

# 13. 最终交付物

项目最终需要提供：

1. 完整项目源代码。
2. Maven 父工程和子模块。
3. Python 项目及依赖文件。
4. Docker Compose 配置。
5. Kafka Topic 初始化脚本。
6. Flink 实时计算任务。
7. Spark 离线计算任务。
8. Iceberg 建表 SQL。
9. Doris 建表 SQL。
10. ODS、DIM、DWD、DWS、ADS 建模脚本。
11. DolphinScheduler 工作流配置。
12. 数据质量检测规则。
13. Prometheus 和 Grafana 监控配置。
14. 单元测试和集成测试。
15. 项目部署文档。
16. 项目架构设计文档。
17. 开发人员使用手册。

# 14. 最终验收标准

必须完成以下业务演示：

模拟电商平台订单业务。

业务流程：

1. MySQL 产生订单数据。
2. Flink CDC 采集订单变更。
3. Kafka 接收订单消息。
4. Flink 进行实时数据清洗。
5. 实时结果写入 Iceberg 和 Doris。
6. Spark 读取历史 Iceberg 数据。
7. Spark 计算每日销售额和用户消费排名。
8. Spark 将结果写回 Iceberg 或 Doris。
9. Doris 提供销售额查询。
10. 数据质量模块验证数据。
11. DolphinScheduler 调度离线任务。

最终通过 SQL 能够查询：

- 每日订单数量。
- 每日销售总额。
- 各地区销售额。
- 商品销售排行榜。
- 用户消费排行榜。
- 实时订单数量。
- 实时销售额。

完成以上功能后，项目即具备一套完整的企业级现代数据仓库基础能力。

---

**开发原则：先构建可运行的核心数据链路，再逐步扩展数据治理、机器学习和 AI 能力。**

# **四、建议的第一期实际开发范围**

虽然上面的文档定义了完整平台，但不建议一次性开发全部模块。

第一期建议只实现下面这条链路：

**第一期：最小可运行版本（MVP）**

优先开发

1. **MySQL**

   创建用户表、订单表、商品表。
2. **Flink CDC + Kafka**

   采集数据库变更并传递事件。
3. **Flink**

   实现实时清洗、订单统计、销售额统计。
4. **Iceberg + MinIO**

   保存历史数据，建立 ODS、DWD、DWS 表。
5. **Spark**

   读取 Iceberg 历史数据，完成离线统计。
6. **Doris**

   建立 ADS 分析表，提供 BI 查询。

**第一期验收结果**

- 实时订单数据能够进入 Doris。
- 历史数据能够进入 Iceberg。
- Spark 能够读取和计算历史数据。
- 实时和离线数据能够分别查询。
- 同一业务指标可以进行数据核对。

## **五、后续扩展方向**

第一期跑通后，再逐步扩展：

| 版本   | 扩展模块             | 实现目标           |
| ---- | ---------------- | -------------- |
| V1.0 | 实时 + 离线数仓        | 完整数据链路         |
| V1.1 | DolphinScheduler | 自动任务调度         |
| V1.2 | 数据治理             | 元数据、质量、血缘      |
| V2.0 | Lakehouse 优化     | Iceberg 深入应用   |
| V2.1 | 机器学习             | 特征工程、模型训练      |
| V3.0 | AI 数据平台          | RAG、Agent、智能分析 |

**最后一个建议：** 项目不要做成单纯的技术组件集合，而应该以电商订单分析作为贯穿始终的业务案例。这样 MySQL、Kafka、Flink、Spark、Iceberg、Doris 每个技术都有实际使用场景，最终形成一套真正可以运行、演示和扩展的企业级数据仓库项目。