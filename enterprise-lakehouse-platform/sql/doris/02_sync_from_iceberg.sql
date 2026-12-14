-- ============================================================================
-- 02_sync_from_iceberg.sql —— Doris 直读 Iceberg 湖仓 + 离线结果导入
-- ============================================================================
-- 思路（文档 2.5：Doris 只存高频分析数据，不无差别复制原始数据）：
--   1. 在 Doris 注册 Iceberg Catalog（JDBC 元数据 + MinIO 对象存储），
--      湖里的 ADS/DWS 表可直接被 Doris 查询（联邦分析，零拷贝）；
--   2. 对 BI 高频访问的报表，用 INSERT INTO ... SELECT 把指定分区
--      同步为 Doris 内表，获得本地存储的查询性能。
--
-- 注意：Catalog 属性名以 Doris 2.1 官方文档为准（本脚本对应
-- apache/doris:doris-all-in-one-2.1.0）；切换 Doris 版本时先核对再执行。
--
-- 凭据管理（文档第 7 节）：本文件为模板，${ENV_VAR} 占位符禁止写入真实值；
-- 由 scripts/init.sh 经 envsubst 渲染后执行，或手工执行：
--   envsubst < sql/doris/02_sync_from_iceberg.sql | mysql -h... analytics
-- ============================================================================

-- --------------------------------------------------------------------------
-- (1) Iceberg JDBC Catalog（与 Flink/Spark 共用同一份元数据，三方口径一致）
-- --------------------------------------------------------------------------
CREATE CATALOG IF NOT EXISTS lakehouse PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "jdbc",
    "uri" = "${ICEBERG_CATALOG_URI}",
    "user" = "${ICEBERG_CATALOG_USER}",
    "password" = "${ICEBERG_CATALOG_PASSWORD}",
    "warehouse_path" = "${ICEBERG_WAREHOUSE}",
    "s3.endpoint" = "${ICEBERG_S3_ENDPOINT}",
    "s3.access_key" = "${MINIO_ACCESS_KEY}",
    "s3.secret_key" = "${MINIO_SECRET_KEY}",
    "s3.region" = "us-east-1"
);

-- 验证：直接查询湖仓明细（联邦查询，不落数据）
-- SELECT dt, COUNT(*) FROM lakehouse.dwd.dwd_order_detail GROUP BY dt;

-- --------------------------------------------------------------------------
-- (2) 离线 ADS 结果同步进 Doris 内表（按分区幂等：先删后插）
--     生产建议由 DolphinScheduler 在 Spark 任务成功后触发
-- --------------------------------------------------------------------------
USE analytics;

-- 每日销售（Unique 模型天然幂等，直接覆盖写）
INSERT INTO ads_daily_sales
SELECT dt, order_count, total_sales, paid_amount, avg_order_value, buyer_count, etl_time
FROM lakehouse.ads.ads_daily_sales
WHERE dt = CURRENT_DATE() - INTERVAL 1 DAY;

INSERT INTO ads_user_spending_rank
SELECT dt, rank_no, user_id, total_amount, order_count, etl_time
FROM lakehouse.ads.ads_user_spending_rank
WHERE dt = CURRENT_DATE() - INTERVAL 1 DAY;

INSERT INTO ads_product_sales_rank
SELECT dt, rank_no, product_id, product_name, category, sales_qty, sales_amount, etl_time
FROM lakehouse.ads.ads_product_sales_rank
WHERE dt = CURRENT_DATE() - INTERVAL 1 DAY;

INSERT INTO ads_region_sales
SELECT dt, region_id, region_name, order_count, total_amount, etl_time
FROM lakehouse.ads.ads_region_sales
WHERE dt = CURRENT_DATE() - INTERVAL 1 DAY;
