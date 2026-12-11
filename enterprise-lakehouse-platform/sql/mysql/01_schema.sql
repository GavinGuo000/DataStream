-- ============================================================================
-- 01_schema.sql —— 业务库建表（MySQL，Docker 挂载自动执行）
-- ============================================================================
-- 业务案例：电商订单分析（文档"最后一个建议"：以订单贯穿全链路）。
-- 命名规范（文档第 5 节）：snake_case；每表含主键、创建/更新时间；
-- 所有字段必须有注释（字段注释即数据字典来源）。
--
-- Flink CDC 前提：MySQL 需开启 binlog（row 格式），已在 docker-compose
-- 的 command 参数中配置，此处创建采集账号并授权。
-- ============================================================================

CREATE DATABASE IF NOT EXISTS shop DEFAULT CHARACTER SET utf8mb4;
USE shop;

-- --------------------------------------------------------------------------
-- 地区维度表
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regions (
    id         INT          NOT NULL AUTO_INCREMENT COMMENT '地区ID',
    name       VARCHAR(64)  NOT NULL COMMENT '地区名称（华东/华北...）',
    province   VARCHAR(64)  NULL COMMENT '所属省份',
    created_at DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id)
) ENGINE = InnoDB COMMENT '收货地区维度表';

-- --------------------------------------------------------------------------
-- 用户表（CDC 采集 → dim_user；第一期订单链路只 JOIN 维度，不直接进事实流）
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS users (
    id            BIGINT      NOT NULL AUTO_INCREMENT COMMENT '用户ID',
    name          VARCHAR(64) NOT NULL COMMENT '用户昵称',
    phone         VARCHAR(32) NULL COMMENT '手机号（治理模块标记为敏感字段）',
    city          VARCHAR(64) NULL COMMENT '所在城市',
    region_id     INT         NULL COMMENT '所属地区，关联 regions.id',
    register_time DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '注册时间',
    created_at    DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at    DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id),
    KEY idx_users_region (region_id)
) ENGINE = InnoDB COMMENT '用户表';

-- --------------------------------------------------------------------------
-- 商品表
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS products (
    id         BIGINT        NOT NULL AUTO_INCREMENT COMMENT '商品ID',
    name       VARCHAR(128)  NOT NULL COMMENT '商品名称',
    category   VARCHAR(64)   NOT NULL COMMENT '商品类目',
    price      DECIMAL(18,2) NOT NULL COMMENT '单价',
    created_at DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (id),
    KEY idx_products_category (category)
) ENGINE = InnoDB COMMENT '商品表';

-- --------------------------------------------------------------------------
-- 订单表 —— 全链路核心事实表（CDC 采集对象）
-- 说明：
--   * id 即业务主键，贯穿 Kafka/Iceberg/Doris 用于幂等去重；
--   * order_time 为事件时间（Watermark 依据）；
--   * status 状态机 CREATED→PAID→SHIPPED / CANCELLED，产生 UPDATE 变更事件。
-- --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS orders (
    id          BIGINT        NOT NULL AUTO_INCREMENT COMMENT '订单ID（业务主键）',
    user_id     BIGINT        NOT NULL COMMENT '下单用户',
    product_id  BIGINT        NOT NULL COMMENT '商品ID',
    region_id   INT           NULL COMMENT '收货地区ID',
    amount      DECIMAL(18,2) NOT NULL COMMENT '订单金额',
    quantity    INT           NOT NULL DEFAULT 1 COMMENT '购买数量',
    status      VARCHAR(32)   NOT NULL DEFAULT 'CREATED' COMMENT '订单状态 CREATED/PAID/SHIPPED/CANCELLED',
    order_time  DATETIME(3)   NOT NULL COMMENT '下单时间（事件时间）',
    created_at  DATETIME      NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    updated_at  DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间（CDC 乱序比较依据）',
    PRIMARY KEY (id),
    KEY idx_orders_user (user_id),
    KEY idx_orders_time (order_time)
) ENGINE = InnoDB COMMENT '订单表（数据链路核心事实表）';

-- --------------------------------------------------------------------------
-- Flink CDC 采集账号（口令经部署脚本注入，此处仅授权结构）
-- docker-compose 初始化时 MYSQL_USER/MYSQL_PASSWORD 已由官方镜像创建，
-- 这里补齐 binlog 复制权限。
-- --------------------------------------------------------------------------
-- 注意：GRANT 的对象名需与实际 .env 中的 MYSQL_USER 一致；
-- 若修改过用户名，请同步修改本行。
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdc_user'@'%';
FLUSH PRIVILEGES;
