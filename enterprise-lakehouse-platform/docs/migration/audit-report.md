# 现状审计报告（docs/migration）

> 审计日期：2026-12-14
> 审计对象：`enterprise-lakehouse-platform` 第一期 MVP 实现（git 跟踪 68 个文件）
> 审计基准：根目录设计蓝图（DataStream/README.md，下称"文档"）+ 项目自身规范（各模块 README 与代码注释中声明的硬约束）

---

## 1. 总体结论

第一期实现整体质量较高：核心链路（MySQL CDC → Kafka → Flink DWD/DWS → Iceberg/Doris）完整可运行，
"SQL 外置 + 配置注入 + 全链路幂等"三大设计原则在 Java 作业与作业 SQL 中得到严格执行，
版本兼容矩阵在父 POM 集中锁定，敏感信息基本实现环境变量注入。

与文档蓝图对照存在 **1 项 P0 违规、3 项 P1 缺口、3 项 P2 偏差**。
P0 与 P1 中可直接落地的部分已随本报告完成改造（见第 4 节），其余列入后续迁移计划。

## 2. 合规项（通过）

| 检查项 | 依据 | 证据 |
| --- | --- | --- |
| 连接参数配置化、无硬编码 | 文档第 7 节 | `MySqlCdcToKafkaJob` 全部 `conf.require(...)`；作业 SQL 仅含 `${...}` 占位符 |
| 密钥不进代码 | 文档第 7 节 | 三份 yml 中口令均为 `${ENV_VAR}`；`.env` 在 .gitignore |
| SQL 资产集中在 sql/ | 文档第 3 节 | mysql/iceberg/doris 三类，唯一事实来源 |
| 全链路幂等 | 文档第 6 节 | Iceberg v2 主键 upsert、Doris Unique Key + label-prefix、Spark dt 分区覆盖 |
| 实时任务六要素显式声明 | 文档第 6 节 | `FlinkJobBootstrap` 集中装配 Checkpoint/重启/Watermark/Offset/去重/Sink 幂等 |
| 不虚报 Exactly-Once | 文档第 6 节 | ingestion README 明确 at-least-once + 下游消重 |
| 不创建空模块 | 文档第 10.10 条 | 各模块 README 声明后续版本模块不占位 |
| 镜像版本锁定 | 文档第 8 节 | compose 全部官方镜像 + 明确 tag |
| Catalog 三端配置化 | 文档 2.4 | Flink/Spark/Doris 均从统一配置构建，切类型不改代码 |
| 表命名与字段注释规范 | 文档第 5 节 | iceberg 建表脚本五层齐备、全字段 COMMENT |
| Docker 环境七项要求 | 文档第 8 节 | 启动/停止/健康检查/持久卷/网络/初始化 SQL/本地说明齐备 |

## 3. 问题清单

### P0 — 违反项目硬约束（本次已修复）

**P0-1 `sql/doris/02_sync_from_iceberg.sql` 硬编码凭据与地址**
- 位置：CREATE CATALOG 语句中 `"password" = "change_me_catalog"`、`"s3.access_key" = "minioadmin"`、`"s3.secret_key" = "minioadmin"`、`"uri" = "jdbc:postgresql://postgres:5432/iceberg"`
- 违反：文档第 7 节"禁止硬编码密码 / Access Key / Secret Key / 生产环境地址"；项目硬约束"所有敏感配置必须通过环境变量注入"
- 影响：该文件是提交进 Git 的 SQL 资产，凭据模板值与真实部署耦合，换环境需改文件、易把生产口令写进仓库
- 修复：改为 `${ENV_VAR}` 占位符，由 `scripts/init.sh` 用 `envsubst` 渲染后执行（与 PlatformConfig 的占位符语法保持一致）

### P1 — 交付物缺口（部分本次修复）

**P1-1 `docs/design/topic-design.md` 悬空引用**（本次已修复）
- `config/application-dev.yml:22` 注释引用 `docs/design/topic-design.md`，文件不存在
- 文档第 13 节交付物要求设计文档；悬空引用误导评审
- 修复：补建 topic-design.md，内容与实际实现（compose/init.sh/作业 SQL 中的 topic 定义）对齐

**P1-2 DWS 窗口聚合缺单元测试**（本次已修复）
- 文档第 9 节要求"SQL 计算测试"、第 10.7 条"重要功能必须提供单元测试"
- 现状：streaming-dwd 有 `OrderDwdCleanSqlTest`，streaming-dws 的窗口聚合口径（分钟事件数、金额求和）无任何测试
- 修复：新增 `OrderWindowAggSqlTest`，用 MiniCluster 批模式验证 TUMBLE 窗口聚合口径

**P1-3 调度与工作流定义缺失**（列入计划）
- 文档第 13 节交付物 11 要求"DolphinScheduler 工作流配置"
- 现状：governance/batch 的 README 描述了调度接入方式（质量检查作上游依赖、维护先于离线任务），但无可直接导入的工作流定义文件
- 建议：V1.1 引入 DolphinScheduler 时补 `scheduler/workflows/`（含 DAG 定义与告警配置），第一期不建空模块

### P2 — 偏差与建议（择要修复）

**P2-1 Makefile `.PHONY` 与实际目标不一致**（本次已修复）
- 声明了不存在的 `spark-all`，遗漏实际存在的 `spark-backfill`、`infra-reset`

**P2-2 质量检查脚本存在 dev 回退默认值**（接受，附注）
- `run_quality_checks.py` 中 `localhost`/`root`/空口令为环境变量缺省回退，仅限本地调试
- 与文档第 7 节不冲突（非生产地址/真实口令），但生产环境应强制显式注入——列入 V1.2 治理增强（fail-fast 校验）

**P2-3 sql/ 组织方式与蓝图目录树不同**（接受）
- 蓝图建议按数仓分层（ods/dim/dwd/dws/ads），实现按引擎（mysql/iceberg/doris）
- 实现方式与"三端共享、避免副本漂移"目标更契合且已在 serving/README 说明，判定为合理偏差

**P2-4 蓝图目录中 warehouse/、tests/、ml-platform/、ai-platform/、kubernetes/ 未创建**（接受）
- 文档 1.1 明确"完整目标目录，不代表第一期全部实现"；建模产物已由 `sql/iceberg` + 建表脚本承载，测试以 Maven 模块内 `src/test` 承载（符合 Java 工程惯例）
- 集成/E2E 测试（文档第 9 节）目前仅覆盖 DWD 清洗单测，完整链路验收依赖 `sql/doris/03_acceptance_queries.sql` 手工执行——列入 V1.1 自动化验收任务

## 4. 本次改造清单

| # | 对应问题 | 变更文件 | 说明 |
| --- | --- | --- | --- |
| 1 | P0-1 | `sql/doris/02_sync_from_iceberg.sql` | Catalog 凭据/地址改 `${ENV_VAR}` 占位符 |
| 2 | P0-1 | `scripts/init.sh` | 新增步骤：envsubst 渲染 02 脚本并在 Doris 就绪后执行（幂等） |
| 3 | P1-1 | `docs/design/topic-design.md` | 新建，与实现一致的 Topic 契约文档 |
| 4 | P1-2 | `streaming/streaming-dws/src/test/.../OrderWindowAggSqlTest.java` | 新建，窗口聚合口径单测 |
| 5 | P2-1 | `Makefile` | 修正 .PHONY 声明 |

验证结果：`mvn test` 全模块 BUILD SUCCESS；OrderDwdCleanSqlTest（2 用例）+ OrderWindowAggSqlTest（1 用例）全部通过。
注：验证中发现 Flink 1.18 批模式解析器不支持 Window TVF 的 `TUMBLE(TABLE ...)` 语法（生产作业为流模式，不受影响），
DWS 单测改用等价的旧式 group window 写法断言同一聚合口径。

## 5. 后续迁移计划（不在本次范围）

1. **V1.1 调度接入**：`scheduler/workflows/` DolphinScheduler 工作流定义（maintenance → batch → quality-check → Doris 同步 DAG + 失败重试/告警）
2. **V1.1 自动化验收**：`tests/e2e/` 端到端链路校验脚本（文档第 9 节六项验证自动断言）
3. **V1.2 治理增强**：元数据/血缘/数据字典模块；质量检查脚本生产环境 fail-fast 凭据校验
4. **文档补全**：docs/deployment（部署手册）、docs/development（开发规范），随 V1.1 一并交付
