package com.enterprise.lakehouse.common.sql;

import com.enterprise.lakehouse.common.config.PlatformConfig;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * SQL 模板工具：从 classpath 读取 .sql 文件、解析 ${VAR} 占位符、按语句切分。
 *
 * <p>为什么把 Flink SQL 放在资源文件而不是内嵌 Java 字符串：
 * <ul>
 *   <li>SQL 可以独立评审、复用给 sql-client 手工执行，也方便 DBA 核对；</li>
 *   <li>占位符在运行时由 {@link PlatformConfig} 注入，密钥不进代码（文档第 7 节）。</li>
 * </ul>
 *
 * <p>约定：SQL 文件内语句以分号结尾分隔；不支持语句体内出现分号
 * （Flink SQL 的 CREATE/INSERT/SET 均无此场景，注释中避免出现分号）。
 */
public final class SqlTemplates {

    private SqlTemplates() {
    }

    /**
     * 读取 classpath 下的 SQL 资源并完成占位符替换。
     *
     * @param classpathResource 例如 "/sql/dwd_orders.sql"
     */
    public static String load(String classpathResource, PlatformConfig conf) {
        try (InputStream in = SqlTemplates.class.getResourceAsStream(classpathResource)) {
            if (in == null) {
                throw new IllegalStateException("找不到 SQL 资源: " + classpathResource);
            }
            String raw = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))
                    .lines().collect(Collectors.joining("\n"));
            return conf.resolvePlaceholders(raw);
        } catch (IOException e) {
            throw new IllegalStateException("读取 SQL 资源失败: " + classpathResource, e);
        }
    }

    /**
     * 将完整 SQL 文本切分为独立语句列表，供逐条执行 / 组装 StatementSet。
     *
     * <p>处理规则：
     * <ul>
     *   <li>丢弃整行 {@code --} 注释与空行（注释仅供阅读，不参与执行）；</li>
     *   <li>按行尾分号切分语句；</li>
     *   <li>返回的每个元素都是可直接交给 TableEnvironment 执行的单条语句。</li>
     * </ul>
     */
    public static List<String> splitStatements(String sqlText) {
        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        for (String line : sqlText.split("\n")) {
            String trimmed = line.trim();
            // 整行注释直接跳过（行内注释保留：Flink 解析器自身支持 -- 注释）
            if (trimmed.isEmpty() || trimmed.startsWith("--")) {
                continue;
            }
            current.append(line).append('\n');
            if (trimmed.endsWith(";")) {
                String stmt = current.toString().trim();
                // 去掉结尾分号
                statements.add(stmt.substring(0, stmt.lastIndexOf(';')).trim());
                current.setLength(0);
            }
        }
        if (!current.toString().trim().isEmpty()) {
            throw new IllegalArgumentException("SQL 文件末尾存在未以分号结束的语句: " + current);
        }
        return statements;
    }
}
