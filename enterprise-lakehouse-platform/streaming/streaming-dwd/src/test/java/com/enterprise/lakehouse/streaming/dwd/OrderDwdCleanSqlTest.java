package com.enterprise.lakehouse.streaming.dwd;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DWD 清洗规则单元测试（文档第 9 节：数据清洗测试；第 10.7 条：重要功能必须有单测）。
 *
 * <p>测试思路：生产作业的清洗逻辑集中在 v_dwd_order_clean 视图（WHERE 过滤 + 标准化），
 * 这里用 VALUES 内嵌表模拟 Debezium 变更事件（含脏数据），执行同口径 SQL，
 * 断言过滤与派生结果。不依赖 Kafka/Iceberg 连接器，任何环境可跑（mvn test）。
 *
 * <p>覆盖用例：
 * <ol>
 *   <li>DELETE 事件（op=D）被丢弃；</li>
 *   <li>金额非法（NULL / 负数）被丢弃；</li>
 *   <li>主键缺失被丢弃；</li>
 *   <li>quantity 空值补 0、dt 由 order_time 派生。</li>
 * </ol>
 */
class OrderDwdCleanSqlTest {

    private static TableEnvironment tEnv;

    @BeforeAll
    static void setUp() {
        // 本地批模式 MiniCluster：有界输入，结果确定，无需外部基础设施
        tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
    }

    /** 与 dwd_orders.sql 中 v_dwd_order_clean 完全同口径的清洗 SQL（源换成 VALUES） */
    private static final String CLEAN_SQL_TEMPLATE =
            "SELECT "
            + "  order_id, "
            + "  COALESCE(quantity, 0) AS quantity, "
            + "  amount, "
            + "  DATE_FORMAT(order_time, 'yyyy-MM-dd') AS dt "
            + "FROM ("
            + "  VALUES "
            + "    (CAST(1 AS BIGINT), 2, CAST(100.50 AS DECIMAL(18,2)), TIMESTAMP '2026-01-01 10:00:00', 'I'), "
            + "    (CAST(2 AS BIGINT), CAST(NULL AS INT), CAST(50.00 AS DECIMAL(18,2)), TIMESTAMP '2026-01-01 10:01:00', 'U'), "
            + "    (CAST(3 AS BIGINT), 1, CAST(-9.99 AS DECIMAL(18,2)), TIMESTAMP '2026-01-01 10:02:00', 'U'), "
            + "    (CAST(4 AS BIGINT), 1, CAST(NULL AS DECIMAL(18,2)), TIMESTAMP '2026-01-01 10:03:00', 'I'), "
            + "    (CAST(5 AS BIGINT), 3, CAST(200.00 AS DECIMAL(18,2)), TIMESTAMP '2026-01-02 09:00:00', 'D'), "
            + "    (CAST(NULL AS BIGINT), 1, CAST(10.00 AS DECIMAL(18,2)), TIMESTAMP '2026-01-02 09:30:00', 'I') "
            + ") AS src(order_id, quantity, amount, order_time, op) "
            + "WHERE op <> 'D' "
            + "  AND order_id IS NOT NULL "
            + "  AND amount IS NOT NULL "
            + "  AND amount >= 0 "
            + "  AND order_time IS NOT NULL";

    @Test
    void dirtyRecordsAreFilteredAndValidRecordsNormalized() throws Exception {
        Table cleaned = tEnv.sqlQuery(CLEAN_SQL_TEMPLATE);

        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> it = cleaned.execute().collect()) {
            it.forEachRemaining(r -> rows.add(Row.copy(r)));
        }

        // 6 条输入：3(D)、4(金额NULL)、5(DELETE)、6(主键NULL) 应被过滤，剩 1、2
        assertEquals(2, rows.size(), "清洗后应只剩 2 条合法记录");

        Row order1 = findById(rows, 1L);
        assertEquals(2, order1.getField("quantity"), "quantity 原值应保留");
        assertEquals("2026-01-01", order1.getField("dt"), "dt 应由 order_time 派生");

        Row order2 = findById(rows, 2L);
        assertEquals(0, order2.getField("quantity"), "quantity 为 NULL 时应补 0");
    }

    @Test
    void deleteEventNeverAppears() throws Exception {
        // 订单 5 是 DELETE 事件且金额合法 —— 只能因为 op='D' 被过滤
        Table cleaned = tEnv.sqlQuery(CLEAN_SQL_TEMPLATE);
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Row> it = cleaned.execute().collect()) {
            it.forEachRemaining(r -> ids.add((Long) r.getField("order_id")));
        }
        assertTrue(!ids.contains(5L), "DELETE 事件不得进入明细层");
    }

    private static Row findById(List<Row> rows, long id) {
        return rows.stream()
                .filter(r -> Long.valueOf(id).equals(r.getField("order_id")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("未找到订单 " + id));
    }
}
