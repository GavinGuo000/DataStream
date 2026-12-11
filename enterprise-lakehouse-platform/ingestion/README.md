# ingestion — 数据采集层

第一期实现 `mysql-cdc`（Flink CDC → Kafka）；postgres-cdc / oracle-cdc / datax / log-collector 为后续版本扩展，按文档要求不创建空模块。

## 链路

```
MySQL shop.orders (binlog)
        │  Flink CDC 增量快照框架（全量无锁 + 增量无缝切换，支持断点恢复）
        ▼
Kafka topic: ods.orders   （Debezium JSON，保留 op / before / after）
```

## 运行前提

1. MySQL 开启 binlog（`infrastructure/docker/docker-compose.yml` 中已配置 row 格式）；
2. CDC 账号具备 `REPLICATION SLAVE, REPLICATION CLIENT, SELECT` 权限（`scripts/init.sh` 自动授权）；
3. Flink 集群 lib 目录含 `flink-sql-connector-mysql-cdc` 与 kafka 连接器（`make jars` 下载）。

## 启动

```bash
make build
make submit-cdc        # 等价于 scripts/submit-job.sh ...MySqlCdcToKafkaJob
```

## 配置项（config/application-dev.yml）

| key | 说明 |
| --- | --- |
| mysql.hostname / port / database | 业务库连接 |
| mysql.username / password | 经环境变量注入，不落盘 |
| mysql.cdc.tables | 采集表清单，如 `shop.orders` |
| kafka.topic.ods-orders | ODS 输出 topic |
| cdc.snapshot.split-size | 全量快照分片行数 |

## 容错语义

- Source：binlog 位点存于 Flink 状态，Checkpoint 恢复不丢事件；
- Sink：Kafka 幂等生产者（at-least-once），重复由下游 Iceberg 主键 upsert 消除；
- 恢复命令：`flink run -d -s <checkpoint-path> ...`（见 scripts/submit-job.sh 注释）。
