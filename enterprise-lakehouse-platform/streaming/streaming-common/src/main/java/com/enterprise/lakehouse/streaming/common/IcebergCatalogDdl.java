package com.enterprise.lakehouse.streaming.common;

import com.enterprise.lakehouse.common.config.PlatformConfig;

/**
 * 生成 Iceberg CREATE CATALOG 语句的辅助类（供作业与集成测试复用）。
 *
 * <p>存在意义：部分场景只需要拿到 DDL 文本（例如打印到日志做变更评审、
 * 或在 SQL Client 手工执行建 Catalog），而 {@link FlinkJobBootstrap#registerIcebergCatalog}
 * 是直接执行的。两者共享同一份拼装逻辑，避免实现漂移。
 */
public final class IcebergCatalogDdl {

    private IcebergCatalogDdl() {
    }

    /**
     * 依据配置拼装 Catalog DDL。
     *
     * <p>配置约定（见 config/application-dev.yml 的 iceberg 段）：
     * <ul>
     *   <li>{@code iceberg.catalog-name}：Catalog 逻辑名，默认 lakehouse；</li>
     *   <li>{@code iceberg.catalog-type}：jdbc / hive / rest；</li>
     *   <li>{@code iceberg.options.*}：透传给 Iceberg FlinkCatalogFactory 的任意选项
     *       （uri / users / password / warehouse / io-impl / s3.endpoint 等）。</li>
     * </ul>
     */
    public static String build(PlatformConfig conf) {
        String catalogName = conf.getOrDefault("iceberg.catalog-name", "lakehouse");
        String catalogType = conf.require("iceberg.catalog-type");

        StringBuilder with = new StringBuilder();
        with.append("'type'='iceberg',\n");
        with.append("  'catalog-type'='").append(catalogType).append("',\n");
        conf.subProperties("iceberg.options.").forEach((k, v) ->
                with.append("  '").append(k).append("'='").append(v).append("',\n"));
        String options = with.substring(0, with.length() - 2);
        return "CREATE CATALOG IF NOT EXISTS " + catalogName + " WITH (\n  " + options + "\n)";
    }
}
