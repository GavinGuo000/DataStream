# serving — 数据服务层

第一期以 Doris 为核心提供 OLAP 查询服务。SQL 资产统一放在根目录 `sql/doris/`
（文档 3 节：SQL 脚本集中管理，避免多处副本漂移）：

| 文件 | 对应文档功能 |
| --- | --- |
| `sql/doris/01_doris_tables.sql` | 库表初始化（Unique/Duplicate 模型选型 + 同步物化视图示例） |
| `sql/doris/02_sync_from_iceberg.sql` | Iceberg Catalog 注册 + 离线结果批量导入 |
| `sql/doris/03_acceptance_queries.sql` | 验收查询清单（7 项指标 + 实时/离线对账） |

## 查询入口

```bash
# FE MySQL 协议
mysql -h127.0.0.1 -P9030 -uroot analytics
```

## 设计约束（文档 2.5）

- Doris 只承载**高频分析数据**：实时明细（dwd_order_rt）、分钟汇总（dws_order_minute）、
  ADS 报表；历史全量留在 Iceberg，通过 Doris Catalog 联邦查询按需访问。
- 表模型按查询场景选择，不统一模型：
  - Flink 重放写入 => Unique Key（幂等）；
  - 报表快照 => 也选 Unique（按业务日期覆盖）；
  - 追加型日志分析（未来）=> Duplicate Key。
- `query-service`（REST API 网关）与 `redis`（结果缓存）为后续版本，不建空模块。
