# streaming — 实时计算层

| 子模块 | 职责 | 链路 |
| --- | --- | --- |
| streaming-common | 作业引导框架：环境参数统一装配、SQL 文件驱动执行、Iceberg Catalog 配置化注册 | — |
| streaming-dwd | 实时明细清洗（`OrderDwdJob` + `sql/dwd_orders.sql`） | Kafka ods.orders → Iceberg dwd + Kafka dwd.order_detail |
| streaming-dws | 实时窗口聚合（`OrderWindowAggJob` + `sql/dws_order_window.sql`） | Kafka dwd.order_detail → Doris 分钟汇总 + 实时明细宽表 |

streaming-etl 的清洗职责已并入 streaming-dwd（第一期单链路，避免空模块）；
streaming-ads / streaming-feature / streaming-jobs 属后续版本。

## 设计要点

- **SQL 即作业**：业务逻辑全部在 `src/main/resources/sql/*.sql`，Java 只做装配；
  `${key}` 占位符运行时由 `PlatformConfig` 注入，代码与配置零硬编码。
- **多 Sink 共享 Source**：文件内 INSERT 语句自动组装为 `StatementSet` 提交，
  一个 Kafka 消费组同时喂 Iceberg 与 Doris 两条输出。
- **幂等策略**：Iceberg 主键 upsert + Doris Unique Key 模型，作业重放安全。
- **Watermark**：DWS 事件时间 `order_time - 5s` 乱序容忍；迟到数据由离线重算兜底。

## 构建与提交

```bash
make build                 # mvn clean package（含单元测试 mvn test 可单独跑）
make submit-dwd            # flink run -d streaming-dwd 作业 jar
make submit-dws            # flink run -d streaming-dws 作业 jar
```

运行前提：`make jars` 已将 kafka / iceberg-flink-runtime / flink-doris-connector
放入 `infrastructure/docker/flink/usrlib`。
