-- ============================================================================
-- 01_create_tables.sql —— Iceberg 湖仓建表脚本（Spark SQL 方言）
-- ============================================================================
-- 执行方式：python batch/spark-jobs/init_lakehouse.py（逐条执行本文件语句）
-- 命名规范（文档 2.4 / 第 5 节）：lakehouse.{ods|dim|dwd|dws|ads}.{层前缀}_{主题}
-- 存储：Parquet（Iceberg 默认写格式）+ MinIO/OSS 对象存储
--
-- 说明：
--   * dwd_order_detail 使用 format-version=2 + write.upsert.enabled，
--     与 Flink 作业声明的 primary-key 对应，是全链路去重的落点；
--   * 每张表都带字段注释与分区策略（文档 4.5：所有表必须提供字段说明、
--     数据类型、主键策略、分区策略、更新方式）。
-- ============================================================================

CREATE DATABASE IF NOT EXISTS lakehouse.ods;
CREATE DATABASE IF NOT EXISTS lakehouse.dim;
CREATE DATABASE IF NOT EXISTS lakehouse.dwd;
CREATE DATABASE IF NOT EXISTS lakehouse.dws;
CREATE DATABASE IF NOT EXISTS lakehouse.ads;

-- --------------------------------------------------------------------------
-- DIM 层：公共维度（sync_dims.py 以 MERGE 方式维护，更新方式=MERGE）
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS lakehouse.dim.dim_user (
    user_id       BIGINT       NOT NULL COMMENT '用户ID（主键）',
    user_name     STRING       COMMENT '用户昵称',
    phone         STRING       COMMENT '手机号（敏感字段，治理模块脱敏）',
    city          STRING       COMMENT '所在城市',
    region_id     INT          COMMENT '所属地区ID',
    register_time TIMESTAMP    COMMENT '注册时间',
    update_time   TIMESTAMP    COMMENT '维度最后更新时间（历史变化管理预留）'
) USING iceberg
COMMENT '用户维度表';

CREATE TABLE IF NOT EXISTS lakehouse.dim.dim_product (
    product_id   BIGINT        NOT NULL COMMENT '商品ID（主键）',
    product_name STRING        COMMENT '商品名称',
    category     STRING        COMMENT '商品类目',
    price        DECIMAL(18,2) COMMENT '单价',
    update_time  TIMESTAMP     COMMENT '维度最后更新时间'
) USING iceberg
COMMENT '商品维度表';

CREATE TABLE IF NOT EXISTS lakehouse.dim.dim_region (
    region_id   INT    NOT NULL COMMENT '地区ID（主键）',
    region_name STRING COMMENT '地区名称',
    province    STRING COMMENT '所属省份'
) USING iceberg
COMMENT '地区维度表';

-- --------------------------------------------------------------------------
-- DWD 层：订单明细事实表
--   主键策略：order_id（Iceberg v2 upsert，Flink 实时写入自动合并）
--   分区策略：dt（业务日期，离线按天裁剪与重算）
--   更新方式：实时 upsert + 离线 INSERT OVERWRITE 分区（重算）
--   注：Flink 作业（streaming-dwd）也会 IF NOT EXISTS 创建同名表，
--       本脚本用于初始化与评审留档，两边字段必须一致。
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS lakehouse.dwd.dwd_order_detail (
    order_id      BIGINT        NOT NULL COMMENT '订单业务主键',
    user_id       BIGINT        COMMENT '下单用户ID',
    product_id    BIGINT        COMMENT '商品ID',
    region_id     INT           COMMENT '收货地区ID',
    amount        DECIMAL(18,2) COMMENT '订单金额（清洗后非空且>=0）',
    quantity      INT           COMMENT '购买数量',
    status        STRING        COMMENT '订单状态',
    order_time    TIMESTAMP     COMMENT '下单时间（事件时间）',
    update_time   TIMESTAMP     COMMENT '业务侧最后更新时间',
    source_system STRING        COMMENT '数据来源，固定 mysql-cdc',
    collect_time  TIMESTAMP     COMMENT '采集处理时间（延迟分析）',
    dt            STRING        NOT NULL COMMENT '业务日期分区 yyyy-MM-dd'
) USING iceberg
PARTITIONED BY (dt)
TBLPROPERTIES (
    'format-version'      = '2',
    'write.upsert.enabled' = 'true',
    'identifier-fields'   = 'order_id'
)
COMMENT '订单明细事实表（全链路权威明细，主键 upsert 去重）';

-- --------------------------------------------------------------------------
-- DWS 层：每日订单汇总（Spark daily_sales.py 动态分区覆盖写入）
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS lakehouse.dws.dws_order_daily (
    dt              STRING        NOT NULL COMMENT '业务日期（分区列）',
    order_count     BIGINT        COMMENT '订单数（去重口径）',
    total_sales     DECIMAL(18,2) COMMENT '销售总额',
    paid_amount     DECIMAL(18,2) COMMENT '已支付金额',
    avg_order_value DECIMAL(18,2) COMMENT '客单价',
    buyer_count     BIGINT        COMMENT '下单用户数',
    etl_time        TIMESTAMP     COMMENT 'ETL 处理时间'
) USING iceberg
PARTITIONED BY (dt)
COMMENT '每日订单汇总（离线精确口径，与实时口径可对账）';

-- --------------------------------------------------------------------------
-- ADS 层：应用报表表（供 Doris/BI 消费）
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS lakehouse.ads.ads_daily_sales (
    dt              STRING        NOT NULL COMMENT '业务日期（分区列）',
    order_count     BIGINT        COMMENT '订单数',
    total_sales     DECIMAL(18,2) COMMENT '销售总额',
    paid_amount     DECIMAL(18,2) COMMENT '已支付金额',
    avg_order_value DECIMAL(18,2) COMMENT '客单价',
    buyer_count     BIGINT        COMMENT '下单用户数',
    etl_time        TIMESTAMP     COMMENT 'ETL 处理时间'
) USING iceberg
PARTITIONED BY (dt)
COMMENT '每日销售报表';

CREATE TABLE IF NOT EXISTS lakehouse.ads.ads_user_spending_rank (
    user_id      BIGINT        NOT NULL COMMENT '用户ID',
    total_amount DECIMAL(18,2) COMMENT '当日消费总额',
    order_count  BIGINT        COMMENT '当日订单数',
    rank_no      INT           COMMENT '消费排名',
    etl_time     TIMESTAMP     COMMENT 'ETL 处理时间',
    dt           STRING        NOT NULL COMMENT '业务日期（分区列）'
) USING iceberg
PARTITIONED BY (dt)
COMMENT '用户消费排行榜';

CREATE TABLE IF NOT EXISTS lakehouse.ads.ads_product_sales_rank (
    product_id   BIGINT        NOT NULL COMMENT '商品ID',
    product_name STRING        COMMENT '商品名称',
    category     STRING        COMMENT '商品类目',
    sales_qty    BIGINT        COMMENT '销量（件）',
    sales_amount DECIMAL(18,2) COMMENT '销售额',
    rank_no      INT           COMMENT '销售额排名',
    etl_time     TIMESTAMP     COMMENT 'ETL 处理时间',
    dt           STRING        NOT NULL COMMENT '业务日期（分区列）'
) USING iceberg
PARTITIONED BY (dt)
COMMENT '商品销售排行榜';

CREATE TABLE IF NOT EXISTS lakehouse.ads.ads_region_sales (
    region_id    INT           NOT NULL COMMENT '地区ID',
    region_name  STRING        COMMENT '地区名称',
    order_count  BIGINT        COMMENT '订单数',
    total_amount DECIMAL(18,2) COMMENT '销售额',
    etl_time     TIMESTAMP     COMMENT 'ETL 处理时间',
    dt           STRING        NOT NULL COMMENT '业务日期（分区列）'
) USING iceberg
PARTITIONED BY (dt)
COMMENT '地区销售报表';
