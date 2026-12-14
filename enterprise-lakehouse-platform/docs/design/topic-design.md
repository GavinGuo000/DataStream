# Kafka Topic 设计（契约文档）

> 本文件是 `config/application-*.yml` 中 `kafka.topic.*` / `kafka.group.*` 的契约说明，
> 与 `scripts/init.sh`（建 topic）、`ingestion`（生产）、`streaming-dwd/dws`（消费）的实现一一对应。
> Topic 或消息格式变更必须同步修改本文件与相关作业 SQL（Schema Evolution 评审入口）。

## 1. Topic 清单

| Topic | 生产方 | 消费方 | 消息格式 | 分区数 | 语义 |
| --- | --- | --- | --- | --- | --- |
| `ods.orders` | ingestion/mysql-cdc（Flink CDC） | streaming-dwd | Debezium JSON（envelope：op / before / after） | 4 | at-least-once，重复由下游 Iceberg 主键 upsert 消除 |
| `dwd.order_detail` | streaming-dwd | streaming-dws | 清洗后明细 JSON（扁平结构，见下） | 4 | append 事件流，一个订单状态变更即一条消息 |

分区数=4 的依据：与 `FLINK_PARALLELISM`（dev=2，test=4）匹配，分区数是消费并行度上限。

## 2. 消息契约

### 2.1 `ods.orders`（Debezium envelope）

由 `JsonDebeziumDeserializationSchema` 输出，保留原始变更语义：

- `op`：`c`（insert）/ `u`（update）/ `d`（delete）/ `r`（快照读）
- `before` / `after`：变更前后整行；`after` 中 DECIMAL 以字符串输出（`decimal.handling.mode=string`）
- DWD 侧以 `debezium-json` 格式映射：列取 `after`（DELETE 取 `before`），`op` 为元数据虚拟列

### 2.2 `dwd.order_detail`（清洗后明细）

与 `common-model` 的 `OrderDetail.java` 及 Iceberg `dwd.dwd_order_detail` 三方对齐，
字段增删需同时修改三处（契约评审入口）：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| order_id | BIGINT | 订单业务主键（MySQL orders.id） |
| user_id / product_id / region_id | BIGINT / BIGINT / INT | 关联维度 |
| amount | DECIMAL(18,2) | 清洗保证非空且 >= 0 |
| quantity | INT | 空值补 0 |
| status | STRING | CREATED / PAID / SHIPPED / CANCELLED |
| order_time / update_time | TIMESTAMP(3) | 事件时间 / 业务更新时间 |
| source_system | STRING | 固定 mysql-cdc |
| collect_time | TIMESTAMP(3) | Flink 采集处理时间（延迟分析） |
| dt | STRING | 业务日期分区 yyyy-MM-dd |

## 3. 消费组

| Group | 作业 | Offset 策略 |
| --- | --- | --- |
| `flink-dwd-orders` | streaming-dwd | `group-offsets`，位点由 Flink Checkpoint 提交（非自动提交） |
| `flink-dws-orders` | streaming-dws | 同上 |

## 4. 口径说明

`dwd.order_detail` 是**变更事件流**：DWS 分钟指标统计的是"事件数/事件金额"；
订单快照口径（去重后精确值）以 Iceberg `dwd_order_detail` 主键表为准，两路可对账
（见 `sql/doris/03_acceptance_queries.sql`）。
