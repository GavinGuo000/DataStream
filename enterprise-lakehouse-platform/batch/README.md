# batch — 离线计算层（Spark SQL + PySpark）

第一期实现 `spark-jobs`（文档 4.3 功能 1~10 中 MVP 相关项）；
spark-etl/dwd/dws/ads 的分层职责通过 SQL 目标库（dws/ads）体现，不再拆空模块。

## 任务清单

| 脚本 | 输入 | 输出 | 说明 |
| --- | --- | --- | --- |
| `sync_dims.py` | MySQL shop 库 | `lakehouse.dim.dim_user / dim_product / dim_region` | 维度 MERGE 同步 |
| `daily_sales.py` | `lakehouse.dwd.dwd_order_detail` | `lakehouse.dws.dws_order_daily`、`lakehouse.ads.ads_daily_sales` | 每日销售汇总 |
| `user_spending_rank.py` | dwd 明细 | `ads.ads_user_spending_rank` | 用户消费排行 |
| `product_top.py` | dwd 明细 + dim_product | `ads.ads_product_sales_rank` | 商品销售排行 |
| `region_sales.py` | dwd 明细 + dim_region | `ads.ads_region_sales` | 地区销售额 |
| `backfill.py` | — | — | 逐日补数编排（失败断点续跑） |

## 运行

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export $(grep -v '^#' ../.env | xargs)   # 加载环境变量
ICEBERG_CATALOG_URI=jdbc:postgresql://localhost:5432/iceberg \
spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 \
    spark-jobs/daily_sales.py --date 2026-01-05
```

## 规范落实

- **业务日期参数**：所有任务支持 `--date`，缺省 T+1 昨天；
- **重跑幂等**：`partitionOverwriteMode=dynamic` + 按 dt 分区覆盖；
- **空数据保护**：源分区无数据时跳过写入并记录日志；
- **敏感信息**：全部经环境变量注入（`iceberg_session.py` 快速失败校验）。
