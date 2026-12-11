-- ============================================================================
-- 03_acceptance_queries.sql —— 第一期验收查询（文档 14 节最终 SQL 验证清单）
-- 在 Doris FE (9030) 执行，逐条核对验收指标。
-- ============================================================================
USE analytics;

-- 1. 每日订单数量 / 每日销售总额（离线精确口径，Spark -> Iceberg -> Doris）
SELECT dt, order_count, total_sales, avg_order_value
FROM ads_daily_sales
ORDER BY dt DESC;

-- 2. 各地区销售额
SELECT dt, region_name, order_count, total_amount
FROM ads_region_sales
WHERE dt = CURRENT_DATE() - INTERVAL 1 DAY
ORDER BY total_amount DESC;

-- 3. 商品销售排行榜
SELECT dt, rank_no, product_name, category, sales_qty, sales_amount
FROM ads_product_sales_rank
WHERE dt = CURRENT_DATE() - INTERVAL 1 DAY AND rank_no <= 10
ORDER BY rank_no;

-- 4. 用户消费排行榜
SELECT dt, rank_no, user_id, total_amount, order_count
FROM ads_user_spending_rank
WHERE dt = CURRENT_DATE() - INTERVAL 1 DAY AND rank_no <= 10
ORDER BY rank_no;

-- 5. 实时订单数量 / 实时销售额（Flink -> Doris 分钟粒度）
SELECT window_start, order_count, total_amount
FROM dws_order_minute
ORDER BY window_start DESC
LIMIT 30;

-- 6. 实时明细钻取（Unique 表点查）
SELECT * FROM dwd_order_rt ORDER BY order_time DESC LIMIT 20;

-- 7. 实时 vs 离线对账（第一期验收："同一业务指标可以进行数据核对"）
--    口径差异说明：实时为"明细事件数"（含状态变更），离线为"去重订单数"，
--    对账时以金额为主指标，事件数允许实时 >= 离线。
SELECT
    r.dt,
    r.rt_amount,
    o.total_sales                       AS offline_amount,
    ROUND(r.rt_amount - o.total_sales, 2) AS diff
FROM (
    SELECT CAST(order_time AS DATE) AS dt, SUM(amount) AS rt_amount
    FROM dwd_order_rt
    GROUP BY 1
) r
JOIN ads_daily_sales o ON r.dt = o.dt
ORDER BY r.dt DESC;
