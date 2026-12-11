package com.enterprise.lakehouse.streaming.dwd;

import com.enterprise.lakehouse.common.config.PlatformConfig;
import com.enterprise.lakehouse.streaming.common.FlinkJobBootstrap;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * 实时明细层（DWD）作业：订单变更清洗 -> Iceberg + Kafka。
 *
 * <p>链路位置（文档 14 节验收流程第 4~5 步）：
 * <pre>
 *   Kafka ods.orders (Debezium JSON)
 *        │  Flink SQL：过滤 / 标准化 / 派生分区列
 *        ├─> Iceberg lakehouse.dwd.dwd_order_detail（主键 upsert，历史数据湖）
 *        └─> Kafka dwd.order_detail（供 DWS 窗口聚合与 Doris 实时明细消费）
 * </pre>
 *
 * <p>作业本体只有"装配"三步，业务逻辑全部在 {@code /sql/dwd_orders.sql}：
 * <ol>
 *   <li>构建环境（Checkpoint、重启策略、时区——见 FlinkJobBootstrap）；</li>
 *   <li>注册 Iceberg Catalog（类型与连接全部来自配置，代码不感知 jdbc/hive/rest）；</li>
 *   <li>执行 SQL 文件：DDL 顺序执行，两条 INSERT 组成 StatementSet
 *       —— 同一份 Kafka Source 复用给两个 Sink，避免重复消费。</li>
 * </ol>
 *
 * <p>清洗与去重策略（文档 4.2 / 第 6 节）：
 * <ul>
 *   <li>DELETE 事件不进明细（第一期语义），无效金额（NULL/负数）过滤并计入质量指标；</li>
 *   <li>乱序与重复：Iceberg 目标表声明 PRIMARY KEY(order_id) 走 upsert 写入，
 *       同一订单的多次变更只保留最新值，天然幂等（重放安全）；</li>
 *   <li>下游 Kafka 明细 topic 是"变更事件流"（append），
 *       供 DWS 做窗口计数时统计的是事件而非订单快照，SQL 中有口径说明。</li>
 * </ul>
 *
 * <p>可直接运行：依赖 Kafka/Iceberg 连接器 jar 在 Flink classpath（make jars）。
 */
public class OrderDwdJob {

    public static void main(String[] args) {
        // 1. 配置（PLATFORM_ENV 决定加载 application-{env}.yml）
        PlatformConfig conf = PlatformConfig.load();

        // 2. 环境 + Table 入口
        StreamTableEnvironment tEnv = FlinkJobBootstrap.createTableEnvironment(conf);

        // 3. 注册湖仓 Catalog（配置抽象，见 IcebergCatalogDdl）
        FlinkJobBootstrap.registerIcebergCatalog(tEnv, conf);

        // 4. 执行作业 SQL（清洗逻辑 + 双写）
        FlinkJobBootstrap.executeSqlFile(tEnv, conf, "/sql/dwd_orders.sql", "streaming-dwd-orders");
    }
}
