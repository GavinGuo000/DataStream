-- ============================================================================
-- dws_order_window.sql —— 实时汇总层作业 SQL
-- ============================================================================
-- 输入 : Kafka topic dwd.order_detail（DWD 作业输出的清洗后明细事件流）
-- 输出1: Doris analytics.dws_order_minute —— 每分钟订单数 / 销售额（验收指标"实时订单数量/实时销售额"）
-- 输出2: Doris analytics.dwd_order_rt     —— 实时订单明细宽表（BI 明细钻取）
--
-- 乱序与迟到（文档 4.2 功能 6~8）：
--   * Watermark = order_time - 5s：容忍 5 秒乱序；
--   * 超过 5 秒的迟到事件默认丢弃（第一期策略），
--     生产可按需加 allowed-lateness + 侧输出，或在离线层用 Spark 全量重算兜底
--     —— 这正是 Lambda 架构"实时近似 + 离线精确"的对账思路（文档 14 节验收第 7 条）。
-- ============================================================================

-- ----------------------------------------------------------------------------
-- (1) Source：DWD 明细事件流（append-only，带事件时间语义）
-- ----------------------------------------------------------------------------
CREATE TEMPORARY TABLE dwd_order_detail_src (
    order_id    BIGINT,
    user_id     BIGINT,
    product_id  BIGINT,
    region_id   INT,
    amount      DECIMAL(18, 2),
    quantity    INT,
    status      STRING,
    order_time  TIMESTAMP(3),
    update_time TIMESTAMP(3),
    dt          STRING,
    -- Event Time + Watermark：窗口计算以业务下单时间为准，而非到达时间
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = '${kafka.topic.dwd-order-detail}',
    'properties.bootstrap.servers' = '${kafka.bootstrap-servers}',
    'properties.group.id' = '${kafka.group.dws}',
    'scan.startup.mode' = 'group-offsets',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true'
);

-- ----------------------------------------------------------------------------
-- (2) Doris Sink 1：分钟级汇总（Unique Key 模型 => 同窗口重复写入自动覆盖，幂等）
-- ----------------------------------------------------------------------------
-- 表结构须与 serving/doris/ddl/01_doris_tables.sql 中 analytics.dws_order_minute 对齐
CREATE TEMPORARY TABLE doris_dws_order_minute (
    window_start TIMESTAMP(3),
    window_end   TIMESTAMP(3),
    order_count  BIGINT,
    total_amount DECIMAL(18, 2)
) WITH (
    'connector' = 'doris',
    'fenodes' = '${doris.fenodes}',
    'table.identifier' = '${doris.database}.dws_order_minute',
    'username' = '${doris.username}',
    'password' = '${doris.password}',
    -- Stream Load 事务标签前缀：故障恢复时用于标识并重续导入批次
    'sink.label-prefix' = 'flink_dws_minute',
    'sink.properties.format' = 'json',
    'sink.properties.read_json_by_line' = 'true',
    -- 攒批参数：2 万行 / 5 秒 / 10MB 任一触发，平衡延迟与导入频率
    'sink.buffer-flush.max-rows' = '20000',
    'sink.buffer-flush.interval' = '5s'
);

-- ----------------------------------------------------------------------------
-- (3) Doris Sink 2：实时订单明细宽表（Unique Key(order_id) => 重放安全）
-- ----------------------------------------------------------------------------
CREATE TEMPORARY TABLE doris_dwd_order_rt (
    order_id   BIGINT,
    user_id    BIGINT,
    product_id BIGINT,
    region_id  INT,
    amount     DECIMAL(18, 2),
    quantity   INT,
    status     STRING,
    order_time TIMESTAMP(3),
    dt         STRING
) WITH (
    'connector' = 'doris',
    'fenodes' = '${doris.fenodes}',
    'table.identifier' = '${doris.database}.dwd_order_rt',
    'username' = '${doris.username}',
    'password' = '${doris.password}',
    'sink.label-prefix' = 'flink_dwd_rt',
    'sink.properties.format' = 'json',
    'sink.properties.read_json_by_line' = 'true',
    'sink.buffer-flush.max-rows' = '20000',
    'sink.buffer-flush.interval' = '5s'
);

-- ----------------------------------------------------------------------------
-- (4) INSERT 1：滚动 1 分钟窗口聚合（文档 2.2 示例的正式化版本）
-- ----------------------------------------------------------------------------
-- 注意：dwd topic 是变更事件流，order_count 口径为"分钟内的明细事件数"；
-- 精确订单口径（去重后）由离线 Spark 链路基于 Iceberg 主键表计算，两路可对账。
INSERT INTO doris_dws_order_minute
SELECT
    window_start,
    window_end,
    COUNT(*)     AS order_count,
    SUM(amount)  AS total_amount
FROM TUMBLE(
    TABLE dwd_order_detail_src,
    DESCRIPTOR(order_time),
    INTERVAL '1' MINUTE
)
GROUP BY window_start, window_end;

-- ----------------------------------------------------------------------------
-- (5) INSERT 2：明细同步进 Doris，支撑实时钻取
-- ----------------------------------------------------------------------------
INSERT INTO doris_dwd_order_rt
SELECT order_id, user_id, product_id, region_id,
       amount, quantity, status, order_time, dt
FROM dwd_order_detail_src;
