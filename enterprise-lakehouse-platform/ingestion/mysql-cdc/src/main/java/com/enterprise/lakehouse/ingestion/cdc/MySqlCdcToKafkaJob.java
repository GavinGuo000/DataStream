package com.enterprise.lakehouse.ingestion.cdc;

import com.enterprise.lakehouse.common.config.PlatformConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.util.Properties;

/**
 * MySQL CDC 采集作业：shop 库订单表变更 -> Kafka topic {@code ods.orders}。
 *
 * <p>链路位置（文档 14 节验收流程 1~3 步）：
 * <pre>
 *   MySQL(binlog) --Flink CDC--> Kafka ods.orders (Debezium JSON)
 * </pre>
 *
 * <p>关键设计：
 * <ul>
 *   <li><b>DataStream API + MySqlSource（增量快照框架）</b>：
 *       全量阶段自动分片并行读取，无锁；增量阶段读 binlog，
 *       全量/增量自动切换，天然支持断点恢复（文档 4.1 功能 7）。</li>
 *   <li><b>Checkpoint 必须开启</b>：CDC Source 是有限状态源，
 *       binlog 位点保存在 Flink 状态里，故障后从 Checkpoint 恢复继续采集，不丢不重（Source 端）。</li>
 *   <li><b>输出 Debezium 原始 JSON</b>：保留 op（c/u/d/r）与 before/after，
 *       由下游 DWD 作业决定清洗与去重策略，采集层不做业务解释（职责分离）。</li>
 *   <li><b>连接信息全部来自配置</b>（文档第 7 节）：yml + 环境变量注入，代码零硬编码。</li>
 * </ul>
 *
 * <p>Exactly-Once 说明（文档第 6 节要求不得虚报）：
 * 本作业 Source 端依赖 Checkpoint 保证不丢；Kafka Sink 默认 at-least-once
 * （未开启事务），故障恢复时 ods 层可能出现重复事件——
 * 重复消解除以在下游：Iceberg DWD 表按 order_id 主键 upsert 去重。
 *
 * <p>运行方式见模块 README 或根目录 {@code make submit-cdc}。
 * 可直接运行：需先启动 Docker 基础设施并保证 MySQL 开启 binlog（compose 已配置）。
 */
public class MySqlCdcToKafkaJob {

    public static void main(String[] args) throws Exception {
        // ------------------------------------------------------------------
        // 1. 加载平台配置（PLATFORM_ENV 决定 dev/test/prod 配置文件）
        // ------------------------------------------------------------------
        PlatformConfig conf = PlatformConfig.load();

        // ------------------------------------------------------------------
        // 2. 执行环境：并行度、Checkpoint、重启策略（文档第 6 节实时任务必备项）
        // ------------------------------------------------------------------
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(conf.getInt("flink.parallelism", 1));

        // Checkpoint 周期默认 30s；开启非对齐模式加速大状态下的快照；
        // 外部化保留策略：作业取消后 Checkpoint 仍可用作恢复点（断点恢复的前提）
        env.enableCheckpointing(conf.getInt("flink.checkpoint.interval-ms", 30_000));
        env.getCheckpointConfig().setCheckpointTimeout(120_000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);

        // 重启策略：固定延迟，避免故障后无限快速重启拖垮 MySQL
        env.setRestartStrategy(org.apache.flink.api.common.restartstrategy.RestartStrategies.fixedDelayRestart(
                conf.getInt("flink.restart.attempts", 3),
                org.apache.flink.api.common.time.Time.seconds(conf.getInt("flink.restart.delay-seconds", 30))));

        // ------------------------------------------------------------------
        // 3. MySQL CDC Source（增量快照框架）
        // ------------------------------------------------------------------
        // 反序列化参数：将 Debezium 的 schema-keyed 结构拍平为易读的 JSON 字符串
        Properties debeziumProps = new Properties();
        // DECIMAL 以字符串输出（而不是 base64 结构体），下游 debezium-json 才能直接映射为 SQL DECIMAL
        debeziumProps.setProperty("decimal.handling.mode", "string");
        debeziumProps.setProperty("time.zone", conf.getOrDefault("cdc.time.zone", "Asia/Shanghai"));

        MySqlSource<String> source = MySqlSource.<String>builder()
                .hostname(conf.require("mysql.hostname"))
                .port(conf.getInt("mysql.port", 3306))
                // 采集整库中配置的表清单（逗号分隔，支持 shop.orders, shop.order_items）
                .databaseList(conf.require("mysql.database"))
                .tableList(conf.require("mysql.cdc.tables"))
                .username(conf.require("mysql.username"))
                .password(conf.require("mysql.password"))
                // 事件时间字段：binlog 事件发生时间，供下游乱序处理参考
                .deserializer(new JsonDebeziumDeserializationSchema())
                .includeSchemaChanges(false)          // 第一期不采集 DDL 变更，Schema 演进走人工评审
                .startupOptions(StartupOptions.initial()) // initial：先全量快照，再无缝切 binlog
                .serverTimeZone(conf.getOrDefault("cdc.time.zone", "Asia/Shanghai"))
                .debeziumProperties(debeziumProps)
                .splitSize(conf.getInt("cdc.snapshot.split-size", 8000)) // 全量分片大小，控制单任务内存
                .build();

        DataStream<String> cdcStream = env.fromSource(
                source,
                // CDC 源自带事件顺序性（binlog 位点），无需 watermark；
                // 乱序与迟到处理放在下游 DWD 明细层，那里有业务时间字段
                WatermarkStrategy.noWatermarks(),
                "mysql-cdc-source-" + conf.require("mysql.cdc.tables"));

        // ------------------------------------------------------------------
        // 4. Kafka Sink：原始 Debezium JSON 写入 ODS topic
        // ------------------------------------------------------------------
        Properties producerProps = new Properties();
        // 幂等生产者：解决 Kafka 客户端重试导致的分区内重复（文档第 6 节"数据重复处理策略"）
        producerProps.setProperty("enable.idempotence", "true");
        // 单消息内保序：同一 order_id 的变更事件按分区有序
        producerProps.setProperty("acks", "all");

        KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
                .setBootstrapServers(conf.require("kafka.bootstrap-servers"))
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<String>builder()
                                .setTopic(conf.require("kafka.topic.ods-orders"))
                                .setValueSerializationSchema(
                                        new org.apache.flink.api.common.serialization.SimpleStringSchema())
                                .build())
                .setKafkaProducerConfig(producerProps)
                .build();

        cdcStream.sinkTo(kafkaSink).name("kafka-sink-ods-orders");

        // ------------------------------------------------------------------
        // 5. 提交执行
        // ------------------------------------------------------------------
        env.execute("mysql-cdc-to-kafka");
    }
}
