package com.enterprise.lakehouse.streaming.dws;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * DWS 窗口聚合口径单元测试（文档第 9 节：SQL 计算测试；第 10.7 条：重要功能必须有单测）。
 *
 * <p>测试思路：生产作业的聚合逻辑集中在 dws_order_window.sql 的 INSERT 1
 * （TUMBLE 滚动 1 分钟窗口 COUNT/SUM），这里用 VALUES 内嵌表模拟 DWD 明细事件流，
 * 执行同口径窗口 SQL，断言窗口划分与指标计算。
 * 不依赖 Kafka/Doris 连接器，任何环境可跑（mvn test）。
 *
 * <p>覆盖用例：
 * <ol>
 *   <li>同一分钟内的多条事件聚合进同一窗口（事件数口径，非去重订单数）；</li>
 *   <li>窗口边界 [start, end)：恰在 10:01:00 的事件归入第二个窗口；</li>
 *   <li>total_amount 为窗口内金额求和，精度 DECIMAL(18,2) 不丢失。</li>
 * </ol>
 */
class OrderWindowAggSqlTest {

    private static TableEnvironment tEnv;

    @BeforeAll
    static void setUp() {
        // 本地批模式 MiniCluster：有界输入，全部窗口在结束时统一触发，结果确定
        tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
    }

    /**
     * 与 dws_order_window.sql INSERT 1 同口径的窗口聚合 SQL（源换成 VALUES）。
     * 注：生产作业为流模式，使用 Window TVF 语法 TUMBLE(TABLE ...)；
     * 批模式解析器不支持该形式，此处用等价的旧式 group window 写法验证同一聚合口径。
     */
    private static final String WINDOW_AGG_SQL =
            "SELECT "
            + "  DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss') AS ws, "
            + "  order_count, "
            + "  total_amount "
            + "FROM ("
            + "  SELECT TUMBLE_START(order_time, INTERVAL '1' MINUTE) AS window_start, "
            + "         COUNT(*) AS order_count, SUM(amount) AS total_amount "
            + "  FROM dwd_order_detail_src "
            + "  GROUP BY TUMBLE(order_time, INTERVAL '1' MINUTE)"
            + ") ORDER BY ws";

    @Test
    void tumbleWindowAggregatesCountAndAmount() throws Exception {
        tEnv.executeSql(
                "CREATE TEMPORARY VIEW dwd_order_detail_src AS "
                + "SELECT * FROM (VALUES "
                + "  (CAST(1 AS BIGINT), CAST(100.50 AS DECIMAL(18,2)), TIMESTAMP '2026-01-01 10:00:10'), "
                + "  (CAST(2 AS BIGINT), CAST(50.00 AS DECIMAL(18,2)), TIMESTAMP '2026-01-01 10:00:30'), "
                + "  (CAST(3 AS BIGINT), CAST(49.50 AS DECIMAL(18,2)), TIMESTAMP '2026-01-01 10:00:59'), "
                + "  (CAST(4 AS BIGINT), CAST(20.00 AS DECIMAL(18,2)), TIMESTAMP '2026-01-01 10:01:00') "
                + ") AS t(order_id, amount, order_time)");

        Table agg = tEnv.sqlQuery(WINDOW_AGG_SQL);
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> it = agg.execute().collect()) {
            it.forEachRemaining(r -> rows.add(Row.copy(r)));
        }

        assertEquals(2, rows.size(), "4 条事件应落在 2 个分钟窗口");

        Row minute1 = rows.get(0);
        assertEquals("2026-01-01 10:00:00", minute1.getField("ws"));
        assertEquals(3L, minute1.getField("order_count"), "10:00 窗口应含 3 条事件");
        assertEquals(0, ((BigDecimal) minute1.getField("total_amount"))
                .compareTo(new BigDecimal("200.00")), "10:00 窗口金额和应为 200.00");

        Row minute2 = rows.get(1);
        assertEquals("2026-01-01 10:01:00", minute2.getField("ws"),
                "恰在整分钟边界的事件应归入新窗口 [start, end)");
        assertEquals(1L, minute2.getField("order_count"));
        assertEquals(0, ((BigDecimal) minute2.getField("total_amount"))
                .compareTo(new BigDecimal("20.00")));
    }
}
