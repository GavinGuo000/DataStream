# lakehouse — 湖仓管理层

技术：Apache Iceberg 1.5.2 + Parquet + MinIO（本地）/ OSS·S3（生产预留）。

## 组成

| 路径 | 说明 |
| --- | --- |
| `table-maintenance/maintenance.py` | 例行维护：小文件合并、快照过期、孤儿文件清理 |
| `../sql/iceberg/01_create_tables.sql` | 全量建表 DDL（唯一事实来源，由 `batch/spark-jobs/init_lakehouse.py` 执行） |

Catalog 注册是**配置化**的（文档 2.4 要求）：

- Flink 侧：`streaming-common` 的 `IcebergCatalogDdl` 从 `iceberg.options.*` 拼装 DDL；
- Spark 侧：`batch/spark-jobs/iceberg_session.py` 从环境变量构建；
- Doris 侧：`sql/doris/02_sync_from_iceberg.sql` 的 CREATE CATALOG。

三端共用同一 JDBC Catalog（PostgreSQL 元数据）+ 同一 warehouse（MinIO），
切换 Hive/REST Catalog 或 OSS 只改配置，不改代码。

## 能力对照（文档 4.4）

| 功能 | 实现位置 |
| --- | --- |
| Catalog / 库表管理 | 三端配置 + init_lakehouse.py |
| Schema Evolution | Iceberg 原生：`ALTER TABLE ... ADD COLUMN` 直接执行 |
| Time Travel | `SELECT ... FOR SYSTEM_TIME AS OF <snapshot_id>`（见下） |
| 分区 | dt 业务日期分区（建表脚本） |
| 文件合并 / 快照清理 / 孤儿清理 | maintenance.py |

## Time Travel 示例

```sql
-- 查看快照历史
SELECT snapshot_id, committed_at, operation FROM lakehouse.dwd.dwd_order_detail$snapshots;
-- 回看指定快照
SELECT * FROM lakehouse.dwd.dwd_order_detail FOR SYSTEM_TIME AS OF <snapshot_id>;
```
