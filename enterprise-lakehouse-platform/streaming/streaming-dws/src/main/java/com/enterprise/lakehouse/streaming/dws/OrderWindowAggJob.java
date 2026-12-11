package com.enterprise.lakehouse.streaming.dws;

import com.enterprise.lakehouse.common.config.PlatformConfig;
import com.enterprise.lakehouse.streaming.common.FlinkJobBootstrap;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * 实时汇总层（DWS/实时 ADS）作业：明细事件流 -> 事件时间窗口聚合 -> Doris。
 *
 * <p>链路位置（文档 14 节验收流程第 5 步，支撑"实时订单数量 / 实时销售额"查询）：
 * <pre>
 *   Kafka dwd.order_detail
 *        │  Flink SQL：Watermark(乱序容忍) + TUMBLE 窗口
 *        ├─> Doris analytics.dws_order_minute（分钟粒度汇总，Unique 键幂等）
 *        └─> Doris analytics.dwd_order_rt（实时明细宽表，Unique(order_id) 幂等）
 * </pre>
 *
 * <p>Sink 幂等设计（文档第 6 节"Sink 幂等性"）：
 * Doris 侧全部使用 Unique Key 模型 + Flink Doris Connector 攒批 Stream Load，
 * 作业重放/重启时同一窗口或同一订单的重复写入是覆盖而非累加，
 * 因此整条实时链路对外表现为"最终一致 + 可重放"，不虚报端到端 Exactly-Once。
 *
 * <p>可直接运行：需要 Doris/Kafka 连接器 jar 在 Flink classpath（make jars）。
 */
public class OrderWindowAggJob {

    public static void main(String[] args) {
        PlatformConfig conf = PlatformConfig.load();

        // 本作业不写 Iceberg，只需标准环境（Checkpoint/重启策略/时区）
        StreamTableEnvironment tEnv = FlinkJobBootstrap.createTableEnvironment(conf);

        // 执行窗口聚合 SQL（Source 1 个，Sink 2 个，StatementSet 共享消费）
        FlinkJobBootstrap.executeSqlFile(tEnv, conf, "/sql/dws_order_window.sql", "streaming-dws-window");
    }
}
