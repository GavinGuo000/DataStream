package com.enterprise.lakehouse.streaming.common;

import com.enterprise.lakehouse.common.config.PlatformConfig;
import com.enterprise.lakehouse.common.sql.SqlTemplates;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Locale;

/**
 * Flink SQL 作业统一引导框架。
 *
 * <p>解决的问题（文档第 10 节：不允许大量重复代码）：
 * <ul>
 *   <li>环境参数（并行度 / Checkpoint / 重启策略 / State Backend）在每个作业里重复配置
 *       —— 收敛到 {@link #createTableEnvironment}，全部从配置读取；</li>
 *   <li>SQL 与代码耦合 —— 作业逻辑写在 resources/sql/*.sql 中，本类负责
 *       读取模板、注入配置占位符、按"DDL 顺序执行 + INSERT 组装 StatementSet"的约定执行；</li>
 *   <li>Iceberg Catalog 类型写死 —— {@link #registerIcebergCatalog} 从配置生成
 *       CREATE CATALOG 语句，jdbc/hadoop/rest 均可通过配置切换（文档 2.4 节）。</li>
 * </ul>
 *
 * <p>SQL 文件执行约定：
 * <pre>
 *   非 INSERT 语句（SET / CREATE CATALOG / CREATE TABLE / CREATE VIEW）：按出现顺序立即执行；
 *   INSERT INTO 语句：收集进 StatementSet，文件末尾统一提交
 *   —— 等价于 SQL Client 的 BEGIN ... END 多语句集，多个 Sink 共享同一份 Source，省一个 Kafka 消费组。
 * </pre>
 */
public final class FlinkJobBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(FlinkJobBootstrap.class);

    private FlinkJobBootstrap() {
    }

    /**
     * 创建并配置好运行参数的 TableEnvironment。
     *
     * <p>实时任务六要素（文档第 6 节）在此集中声明：
     * Checkpoint 周期、State Backend（集群 flink-conf 决定，此处只设语义相关参数）、
     * 重启策略、消费 Offset 策略（SQL WITH 子句）、Watermark（SQL DDL）、
     * 重复处理（下游主键表 upsert）、Sink 幂等（Doris Stream Load label / Iceberg 主键）。
     */
    public static StreamTableEnvironment createTableEnvironment(PlatformConfig conf) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(conf.getInt("flink.parallelism", 1));

        // ---- Checkpoint：作业容错的基础，CDC/状态恢复都依赖它 ----
        env.enableCheckpointing(conf.getInt("flink.checkpoint.interval-ms", 30_000));
        env.getCheckpointConfig().setCheckpointTimeout(
                conf.getInt("flink.checkpoint.timeout-ms", 120_000));
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(
                conf.getInt("flink.checkpoint.min-pause-ms", 5_000));
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(
                conf.getInt("flink.checkpoint.tolerable-failures", 3));
        // 两次 Checkpoint 之间间隔过短会拖慢吞吐，这里限制快照并发为 1

        // ---- 重启策略：固定延迟，超限后作业失败交由调度/人工处理 ----
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                conf.getInt("flink.restart.attempts", 3),
                Time.seconds(conf.getInt("flink.restart.delay-seconds", 30))));

        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        // 本地时区，保证 TIMESTAMP 与 Doris/Iceberg 中的 datetime 一致
        tEnv.getConfig().setLocalTimeZone(
                java.time.ZoneId.of(conf.getOrDefault("flink.local-time-zone", "Asia/Shanghai")));
        // Checkpoint 模式下 mini-batch 聚合可显著降低状态访问与 Sink 提交频率
        tEnv.getConfig().getConfiguration().setString("table.exec.state.ttl",
                conf.getOrDefault("flink.state.ttl", "36 h"));
        return tEnv;
    }

    /**
     * 执行 classpath SQL 文件：DDL 顺序执行，INSERT 组装成 StatementSet 一次性提交。
     *
     * @param tEnv     目标环境
     * @param conf     配置（用于 ${VAR} 占位符解析）
     * @param sqlFile  classpath 资源路径，如 /sql/dwd_orders.sql
     * @param jobName  作业名（StatementSet 提交日志用）
     */
    public static void executeSqlFile(StreamTableEnvironment tEnv,
                                      PlatformConfig conf,
                                      String sqlFile,
                                      String jobName) {
        String rendered = SqlTemplates.load(sqlFile, conf);
        List<String> statements = SqlTemplates.splitStatements(rendered);

        StatementSet statementSet = tEnv.createStatementSet();
        int inserts = 0;
        for (String stmt : statements) {
            String head = stmt.toUpperCase(Locale.ROOT);
            if (head.startsWith("INSERT INTO") || head.startsWith("INSERT OVERWRITE")) {
                statementSet.addInsertSql(stmt);
                inserts++;
            } else {
                // DDL / SET / CREATE VIEW：立即执行，后续语句才能引用
                LOG.info("[{}] 执行 DDL: {}", jobName, firstLine(stmt));
                tEnv.executeSql(stmt);
            }
        }

        if (inserts == 0) {
            throw new IllegalStateException("SQL 文件 " + sqlFile + " 中没有 INSERT 语句，作业无事可做");
        }
        LOG.info("[{}] 提交 {} 条 INSERT 组成的 StatementSet", jobName, inserts);
        // execute() 非阻塞返回 JobClient；此处等待结束以便本地调试看到异常。
        // 集群提交时 flink run -d 同样适用：作业失败信息会体现在 JobManager 日志。
        try {
            statementSet.execute().await();
        } catch (Exception e) {
            throw new RuntimeException("作业 " + jobName + " 执行失败", e);
        }
    }

    /**
     * 从配置注册 Iceberg Catalog（配置抽象：Catalog 类型 / 元数据库 / 对象存储全部可换）。
     *
     * <p>第一期默认 JDBC Catalog（元数据在 PostgreSQL）+ S3FileIO（MinIO），
     * 生产切 OSS/S3、切 Hive Catalog 只改配置与依赖 jar，不改代码。
     *
     * <p>本方法生成并执行 CREATE CATALOG IF NOT EXISTS 语句，
     * SQL 文件中直接 {@code USE CATALOG lakehouse} 即可使用。
     */
    public static void registerIcebergCatalog(StreamTableEnvironment tEnv, PlatformConfig conf) {
        // DDL 拼装逻辑收敛在 IcebergCatalogDdl，本方法只负责执行
        String ddl = IcebergCatalogDdl.build(conf);
        LOG.info("注册 Iceberg Catalog:\n{}", ddl);
        tEnv.executeSql(ddl);
    }

    private static String firstLine(String stmt) {
        int idx = stmt.indexOf('\n');
        return idx < 0 ? stmt : stmt.substring(0, idx) + " ...";
    }
}
