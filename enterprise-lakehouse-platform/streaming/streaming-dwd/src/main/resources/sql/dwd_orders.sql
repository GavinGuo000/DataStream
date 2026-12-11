-- ============================================================================
-- dwd_orders.sql —— 实时明细层作业 SQL
-- ============================================================================
-- 输入 : Kafka topic ods.orders（Flink CDC 输出的 Debezium JSON）
-- 输出1: Iceberg lakehouse.dwd.dwd_order_detail（主键 upsert，历史明细权威表）
-- 输出2: Kafka topic dwd.order_detail（清洗后的变更事件流，供 DWS / Doris 实时链路）
--
-- 约定（由 FlinkJobBootstrap 执行）：
--   * 非 INSERT 语句按顺序立即执行；INSERT 语句合并为一个 StatementSet 提交；
--   * ${xxx} 占位符在运行时由 PlatformConfig 注入，禁止在此文件写死地址与口令；
--   * Catalog 已由 Java 侧注册为 lakehouse，本文件直接使用三段式表名。
-- ============================================================================

-- 保证目标库存在（幂等，作业重启安全）
CREATE DATABASE IF NOT EXISTS lakehouse.dwd;

-- ----------------------------------------------------------------------------
-- (1) ODS Source：消费 CDC 变更流
-- ----------------------------------------------------------------------------
-- debezium-json 说明：
--   * 列定义映射 Debezium envelope 的 after 字段（DELETE 事件取 before）；
--   * op 为格式内置元数据列（I=新增/快照读, U=更新, D=删除）；
--   * ignore-parse-errors=true：脏消息跳过不炸作业，配合治理模块统计丢弃量。
CREATE TEMPORARY TABLE ods_orders_kafka (
    order_id    BIGINT,
    user_id     BIGINT,
    product_id  BIGINT,
    region_id   INT,
    amount      DECIMAL(18, 2),
    quantity    INT,
    status      STRING,
    order_time  TIMESTAMP(3),
    update_time TIMESTAMP(3),
    -- Debezium 变更类型元数据列（虚拟列，不占 topic 存储）
    op STRING METADATA FROM 'value.op_type' VIRTUAL
) WITH (
    'connector' = 'kafka',
    'topic' = '${kafka.topic.ods-orders}',
    'properties.bootstrap.servers' = '${kafka.bootstrap-servers}',
    -- Offset 策略：跟随消费组位点。位点由 Flink Checkpoint 提交（非自动提交），
    -- 故障恢复从上次 checkpoint 位点重放 => at-least-once，重复由主键 upsert 消除
    'properties.group.id' = '${kafka.group.dwd}',
    'scan.startup.mode' = 'group-offsets',
    'format' = 'debezium-json',
    'debezium-json.ignore-parse-errors' = 'true'
);

-- ----------------------------------------------------------------------------
-- (2) Iceberg DWD 目标表（作业自建，IF NOT EXISTS 幂等）
-- ----------------------------------------------------------------------------
-- 关键点：
--   * format-version=2 + primary-key：启用 Iceberg Flink Sink 的 upsert 模式，
--     按 order_id 合并变更事件 —— 这是全链路"数据不重"的落点；
--   * 分区列 dt 由 order_time 派生，支持按天裁剪与离线重算（文档第 5 节）；
--   * 字段注释即数据字典（文档 5 节：所有表必须提供字段注释）。
CREATE TABLE IF NOT EXISTS lakehouse.dwd.dwd_order_detail (
    order_id      BIGINT        NOT NULL COMMENT '订单业务主键（MySQL orders.id）',
    user_id       BIGINT        COMMENT '下单用户 ID',
    product_id    BIGINT        COMMENT '商品 ID',
    region_id     INT           COMMENT '收货地区 ID，关联 dim_region',
    amount        DECIMAL(18, 2) COMMENT '订单金额，清洗后保证非空且 >= 0',
    quantity      INT           COMMENT '购买数量',
    status        STRING        COMMENT '订单状态 CREATED/PAID/SHIPPED/CANCELLED',
    order_time    TIMESTAMP(3)  COMMENT '下单时间（事件时间）',
    update_time   TIMESTAMP(3)  COMMENT '业务侧最后更新时间',
    source_system STRING        COMMENT '数据来源系统，固定 mysql-cdc',
    collect_time  TIMESTAMP(3)  COMMENT 'Flink 采集处理时间，用于延迟分析',
    dt            STRING        COMMENT '业务日期分区 yyyy-MM-dd',
    PRIMARY KEY (order_id) NOT ENFORCED
) PARTITIONED BY (dt)
WITH (
    'format-version' = '2',
    'primary-key'    = 'order_id'
);

-- ----------------------------------------------------------------------------
-- (3) Kafka DWD Sink：清洗后的明细变更事件流
-- ----------------------------------------------------------------------------
-- 口径说明：本 topic 是 append 事件流（一个订单状态变更即一条消息），
-- 下游实时窗口指标统计的是"事件数/事件金额"；订单快照口径请以
-- Iceberg dwd_order_detail 主键表（或 Doris Unique 表）为准。
CREATE TEMPORARY TABLE dwd_order_detail_kafka (
    order_id      BIGINT,
    user_id       BIGINT,
    product_id    BIGINT,
    region_id     INT,
    amount        DECIMAL(18, 2),
    quantity      INT,
    status        STRING,
    order_time    TIMESTAMP(3),
    update_time   TIMESTAMP(3),
    source_system STRING,
    collect_time  TIMESTAMP(3),
    dt            STRING
) WITH (
    'connector' = 'kafka',
    'topic' = '${kafka.topic.dwd-order-detail}',
    'properties.bootstrap.servers' = '${kafka.bootstrap-servers}',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true'
);

-- ----------------------------------------------------------------------------
-- (4) 清洗视图：统一业务口径（文档 4.5 DWD 职责）
-- ----------------------------------------------------------------------------
-- 规则：
--   * 丢弃物理删除事件（op=D）：第一期明细只保留有效订单；
--   * 主键缺失、金额非法（NULL/负数）的记录过滤 —— 与治理模块
--     governance/data-quality/rules.yml 中的规则保持同一口径；
--   * 标准化：quantity 补 0、来源系统打标、派生分区日期。
CREATE TEMPORARY VIEW v_dwd_order_clean AS
SELECT
    order_id,
    user_id,
    product_id,
    region_id,
    amount,
    COALESCE(quantity, 0)                          AS quantity,
    status,
    order_time,
    update_time,
    'mysql-cdc'                                    AS source_system,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))        AS collect_time,
    DATE_FORMAT(order_time, 'yyyy-MM-dd')          AS dt
FROM ods_orders_kafka
WHERE op <> 'D'
  AND order_id IS NOT NULL
  AND amount IS NOT NULL
  AND amount >= 0
  AND order_time IS NOT NULL;

-- ----------------------------------------------------------------------------
-- (5) 双写（StatementSet 内两条 INSERT 共享同一 Source）
-- ----------------------------------------------------------------------------
INSERT INTO lakehouse.dwd.dwd_order_detail
SELECT * FROM v_dwd_order_clean;

INSERT INTO dwd_order_detail_kafka
SELECT * FROM v_dwd_order_clean;
