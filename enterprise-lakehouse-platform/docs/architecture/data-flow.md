# 数据流转设计（第一期）

## Topic 契约

| Topic | 生产者 | 格式 | 语义 | 消费者 |
| --- | --- | --- | --- | --- |
| `ods.orders` | ingestion/mysql-cdc | Debezium JSON（含 op/before/after） | 变更事件流，at-least-once | streaming-dwd |
| `dwd.order_detail` | streaming-dwd | 平铺 JSON（字段=OrderDetail 契约） | 清洗后明细事件流 | streaming-dws |

## 分层落库

| 层 | 存储 | 表 | 写入方式 | 幂等机制 |
| --- | --- | --- | --- | --- |
| ODS | Kafka | ods.orders | append | 不幂等（原始流，下游负责解释） |
| DWD | Iceberg | dwd.dwd_order_detail | upsert | 主键 order_id（format-v2） |
| DWD | Doris | dwd_order_rt | Stream Load | Unique Key(order_id) |
| DWS | Doris | dws_order_minute | Stream Load | Unique Key(window_start) |
| DWS/ADS | Iceberg | dws_order_daily / ads_* | INSERT OVERWRITE | 动态分区覆盖（按 dt 重跑安全） |

## 端到端一致性声明（文档第 6 节要求如实描述）

- **Source**：CDC binlog 位点入 Flink 状态，Checkpoint 恢复不丢；
- **传输**：Kafka 幂等生产者，分区内不重不乱；故障窗口内可能重复投递（at-least-once）；
- **Sink**：Iceberg 主键 upsert / Doris Unique 模型吸收重复 ⇒ **最终一致 + 可重放**；
- **不宣称端到端 Exactly-Once**（未启用 Kafka 事务与 Doris 两阶段提交）。

## 时间语义

- 事件时间 = `orders.order_time`（下单时间）；
- DWS 窗口 Watermark = order_time − 5s；迟到 5s 以上丢弃，由离线重算兜底；
- 业务日期 `dt` 由 order_time 派生，贯穿 Kafka/Iceberg/Doris 分区。

## 失败恢复手册

| 故障 | 恢复动作 |
| --- | --- |
| TaskManager 挂 | 固定延迟重启策略自动拉起，从 Checkpoint 恢复 |
| 作业取消后重启 | `flink run -s s3://lakehouse/flink-savepoints/<sp> ...` |
| DWD 逻辑改错需回灌 | 重置消费组位点重放，Iceberg/Doris 主键覆盖，无需清表 |
| 离线某天数据错误 | `backfill.py --start D --end D` 分区覆盖重算 |
