-- ============================================================================
-- 01_doris_tables.sql —— Doris 分析库初始化（文档 4.6 / 2.5 节）
-- 执行：mysql 客户端连 Doris FE 9030 端口（scripts/init.sh 自动执行）
--
-- 表模型选择（文档 4.6：不要所有表用同一种模型）：
--   * dwd_order_rt      -> Unique Key(order_id)：Flink 重放幂等，明细钻取
--   * dws_order_minute  -> Unique Key(window_start)：窗口结果覆盖式更新
--   * ads_*             -> Duplicate Key：离线批量导入的报表快照，保留写入原貌
--   * 物化视图示例      -> 在明细表上预聚合，演示多维分析加速
-- ============================================================================

CREATE DATABASE IF NOT EXISTS analytics;
USE analytics;

-- --------------------------------------------------------------------------
-- 实时订单明细宽表（Flink DWS 作业直写；Unique 模型按订单号幂等）
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dwd_order_rt (
    order_id   BIGINT        NOT NULL COMMENT '订单ID（Unique 键）',
    user_id    BIGINT        COMMENT '用户ID',
    product_id BIGINT        COMMENT '商品ID',
    region_id  INT           COMMENT '地区ID',
    amount     DECIMAL(18,2) COMMENT '订单金额',
    quantity   INT           COMMENT '数量',
    status     VARCHAR(32)   COMMENT '订单状态',
    order_time DATETIME(3)   COMMENT '下单时间',
    dt         DATE          COMMENT '业务日期'
) ENGINE = OLAP
UNIQUE KEY(order_id)
PARTITION BY date_trunc('day', order_time)
DISTRIBUTED BY HASH(order_id) BUCKETS 1
PROPERTIES (
    "replication_num" = "1",          -- 单机开发环境；生产 >=3
    "enable_unique_key_merge_on_write" = "true"  -- 写时合并，点查性能更好
);

-- --------------------------------------------------------------------------
-- 分钟级实时汇总（验收指标：实时订单数量 / 实时销售额）
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dws_order_minute (
    window_start DATETIME(3)   NOT NULL COMMENT '窗口开始时间（Unique 键）',
    window_end   DATETIME(3)   COMMENT '窗口结束时间',
    order_count  BIGINT        COMMENT '窗口内明细事件数',
    total_amount DECIMAL(18,2) COMMENT '窗口内销售额'
) ENGINE = OLAP
UNIQUE KEY(window_start)
DISTRIBUTED BY HASH(window_start) BUCKETS 1
PROPERTIES ("replication_num" = "1");

-- --------------------------------------------------------------------------
-- ADS 报表表（由 02_sync_from_iceberg.sql 从 Iceberg 批量导入）
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ads_daily_sales (
    dt              DATE          NOT NULL COMMENT '业务日期',
    order_count     BIGINT        COMMENT '订单数（离线精确口径）',
    total_sales     DECIMAL(18,2) COMMENT '销售总额',
    paid_amount     DECIMAL(18,2) COMMENT '已支付金额',
    avg_order_value DECIMAL(18,2) COMMENT '客单价',
    buyer_count     BIGINT        COMMENT '下单用户数',
    etl_time        DATETIME      COMMENT 'ETL 时间'
) ENGINE = OLAP
UNIQUE KEY(dt)
DISTRIBUTED BY HASH(dt) BUCKETS 1
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS ads_user_spending_rank (
    dt           DATE          NOT NULL COMMENT '业务日期',
    rank_no      INT           NOT NULL COMMENT '排名',
    user_id      BIGINT        COMMENT '用户ID',
    total_amount DECIMAL(18,2) COMMENT '消费总额',
    order_count  BIGINT        COMMENT '订单数',
    etl_time     DATETIME      COMMENT 'ETL 时间'
) ENGINE = OLAP
UNIQUE KEY(dt, rank_no)
DISTRIBUTED BY HASH(dt) BUCKETS 1
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS ads_product_sales_rank (
    dt           DATE          NOT NULL COMMENT '业务日期',
    rank_no      INT           NOT NULL COMMENT '排名',
    product_id   BIGINT        COMMENT '商品ID',
    product_name VARCHAR(128)  COMMENT '商品名称',
    category     VARCHAR(64)   COMMENT '类目',
    sales_qty    BIGINT        COMMENT '销量',
    sales_amount DECIMAL(18,2) COMMENT '销售额',
    etl_time     DATETIME      COMMENT 'ETL 时间'
) ENGINE = OLAP
UNIQUE KEY(dt, rank_no)
DISTRIBUTED BY HASH(dt) BUCKETS 1
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS ads_region_sales (
    dt           DATE         NOT NULL COMMENT '业务日期',
    region_id    INT          NOT NULL COMMENT '地区ID',
    region_name  VARCHAR(64)  COMMENT '地区名称',
    order_count  BIGINT       COMMENT '订单数',
    total_amount DECIMAL(18,2) COMMENT '销售额',
    etl_time     DATETIME     COMMENT 'ETL 时间'
) ENGINE = OLAP
UNIQUE KEY(dt, region_id)
DISTRIBUTED BY HASH(dt) BUCKETS 1
PROPERTIES ("replication_num" = "1");

-- --------------------------------------------------------------------------
-- 同步物化视图示例（文档 4.6 功能 6）：
-- 在实时明细上预聚合"每用户当日订单数/金额"，加速用户维度查询。
-- 同步 MV 限制：仅支持列重排/过滤/简单聚合，复杂口径用异步 MV。
-- --------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_user_daily AS
SELECT user_id, dt, COUNT(*) AS cnt, SUM(amount) AS amt
FROM dwd_order_rt
GROUP BY user_id, dt;
