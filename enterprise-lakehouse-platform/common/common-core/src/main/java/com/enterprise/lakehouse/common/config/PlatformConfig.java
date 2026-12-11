package com.enterprise.lakehouse.common.config;

import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 平台统一配置加载器。
 *
 * <p>设计目标（对应文档第 7 节"配置管理规范"）：
 * <ul>
 *   <li>所有连接参数（MySQL / Kafka / Iceberg / Doris / MinIO）配置化，禁止硬编码；</li>
 *   <li>按环境加载 {@code config/application-{env}.yml}（env 由 PLATFORM_ENV 决定，默认 dev）；</li>
 *   <li>支持三层覆盖，优先级从高到低：
 *       JVM 系统属性(-Dkey=value) &gt; 环境变量 &gt; yml 文件；</li>
 *   <li>yml 中的 {@code ${ENV_VAR}} 占位符在加载时自动用环境变量替换，
 *       敏感信息（密码/AK/SK）只出现在 .env，不出现在代码与提交文件中。</li>
 * </ul>
 *
 * <p>使用方式：
 * <pre>{@code
 * PlatformConfig conf = PlatformConfig.load();
 * String brokers = conf.require("kafka.bootstrap-servers");
 * }</pre>
 *
 * <p>线程安全：加载后为只读快照，可安全共享。
 */
public final class PlatformConfig {

    /** 占位符语法：${SOME_ENV_VAR}、${some.config.key}（允许点、横线、下划线） */
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z0-9_.\\-]+)}");

    /** 扁平化后的配置项（key 为点分路径，如 kafka.bootstrap-servers） */
    private final Properties flat;

    private PlatformConfig(Properties flat) {
        this.flat = flat;
    }

    // ------------------------------------------------------------------
    // 加载入口
    // ------------------------------------------------------------------

    /**
     * 按默认规则加载配置：
     * 环境变量 PLATFORM_ENV（dev/test/prod）决定配置文件名。
     */
    public static PlatformConfig load() {
        String env = System.getenv().getOrDefault("PLATFORM_ENV", "dev");
        return load(env);
    }

    /**
     * 显式指定环境加载。
     *
     * <p>查找顺序：
     * <ol>
     *   <li>文件系统路径 {@code config/application-{env}.yml}（本地开发，工作目录=项目根）；</li>
     *   <li>classpath 中 {@code application-{env}.yml}（打包进 jar 的场景）。</li>
     * </ol>
     *
     * @throws IllegalStateException 两个位置都找不到配置文件时抛出，避免静默使用空配置
     */
    public static PlatformConfig load(String env) {
        String fileName = "application-" + env + ".yml";
        InputStream in = tryOpenFile("config/" + fileName);
        if (in == null) {
            in = PlatformConfig.class.getClassLoader().getResourceAsStream(fileName);
        }
        if (in == null) {
            throw new IllegalStateException(
                    "找不到配置文件: config/" + fileName + "（也不在 classpath 中）。"
                            + "请确认 PLATFORM_ENV 设置以及运行目录。");
        }
        try (InputStream stream = in) {
            Map<String, Object> tree = new Yaml().load(stream);
            Properties flat = new Properties();
            flatten("", tree, flat);
            return new PlatformConfig(flat);
        } catch (IOException e) {
            throw new IllegalStateException("读取配置文件失败: " + fileName, e);
        }
    }

    private static InputStream tryOpenFile(String path) {
        try {
            java.io.File f = new java.io.File(path);
            return f.isFile() ? new java.io.FileInputStream(f) : null;
        } catch (IOException e) {
            return null;
        }
    }

    /** 将嵌套 yml 树扁平化为点分 key，例如 iceberg.s3.endpoint */
    @SuppressWarnings("unchecked")
    private static void flatten(String prefix, Map<String, Object> node, Properties out) {
        for (Map.Entry<String, Object> e : node.entrySet()) {
            String key = prefix.isEmpty() ? e.getKey() : prefix + "." + e.getKey();
            Object v = e.getValue();
            if (v instanceof Map) {
                flatten(key, (Map<String, Object>) v, out);
            } else if (v != null) {
                out.setProperty(key, String.valueOf(v));
            }
        }
    }

    // ------------------------------------------------------------------
    // 读取 API
    // ------------------------------------------------------------------

    /**
     * 读取配置项。覆盖优先级：系统属性 &gt; 环境变量（key 转大写、点/横线转下划线） &gt; yml。
     * yml 值中的 ${VAR} 占位符会被环境变量替换。
     *
     * @return 未配置时返回 null
     */
    public String get(String key) {
        // 1. -D 系统属性优先（便于提交时用 -Dkafka.bootstrap-servers=... 临时覆盖）
        String sys = System.getProperty(key);
        if (sys != null) {
            return sys;
        }
        // 2. 环境变量（K8S / Docker 注入场景）
        String envKey = key.toUpperCase().replace('.', '_').replace('-', '_');
        String env = System.getenv(envKey);
        if (env != null) {
            return env;
        }
        // 3. yml 值，并解析其中的 ${ENV_VAR} 占位符
        String raw = flat.getProperty(key);
        return raw == null ? null : resolvePlaceholders(raw);
    }

    /** 必填配置：缺失时快速失败，避免作业带着空连接参数运行到一半才报错 */
    public String require(String key) {
        String v = get(key);
        if (v == null || v.trim().isEmpty()) {
            throw new IllegalStateException("缺少必填配置项: " + key
                    + "（请检查 config/application-*.yml、环境变量或 .env）");
        }
        return v;
    }

    /** 带默认值读取 */
    public String getOrDefault(String key, String defaultValue) {
        String v = get(key);
        return (v == null || v.trim().isEmpty()) ? defaultValue : v;
    }

    /** 读取整型配置 */
    public int getInt(String key, int defaultValue) {
        String v = get(key);
        return (v == null || v.trim().isEmpty()) ? defaultValue : Integer.parseInt(v.trim());
    }

    /**
     * 将某个前缀下的全部配置导出为 Properties，用于批量填充 Flink SQL 的 WITH 子句。
     * 例如 prefix="iceberg." 时，iceberg.s3.endpoint -> s3.endpoint。
     */
    public Properties subProperties(String prefix) {
        Properties out = new Properties();
        for (String key : flat.stringPropertyNames()) {
            if (key.startsWith(prefix)) {
                String v = get(key);
                if (v != null) {
                    out.setProperty(key.substring(prefix.length()), v);
                }
            }
        }
        return out;
    }

    // ------------------------------------------------------------------
    // 占位符解析
    // ------------------------------------------------------------------

    /**
     * 把文本中所有 ${VAR} 替换为环境变量 / 系统属性 / 本配置中的值。
     * 供 {@link com.enterprise.lakehouse.common.sql.SqlTemplates} 渲染 SQL 模板使用。
     *
     * @throws IllegalStateException 占位符无法解析时抛错（宁可失败，不可把 ${VAR} 字面量带进生产）
     */
    public String resolvePlaceholders(String text) {
        Matcher m = PLACEHOLDER.matcher(text);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String var = m.group(1);
            String value = System.getProperty(var);
            if (value == null) {
                value = System.getenv(var);
            }
            if (value == null) {
                value = flat.getProperty(var);
            }
            if (value == null) {
                throw new IllegalStateException("无法解析占位符 ${" + var + "}：环境变量与配置中均不存在");
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(value));
        }
        m.appendTail(sb);
        return sb.toString();
    }
}
