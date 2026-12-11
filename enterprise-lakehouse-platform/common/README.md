# common — 公共模块

| 子模块 | 职责 |
| --- | --- |
| common-core | `PlatformConfig` 配置加载（yml + 环境变量 + 系统属性三层覆盖）、`SqlTemplates` SQL 模板与占位符解析 |
| common-model | 跨模块数据模型（订单明细 JSON 契约） |

- 依赖方向：`ingestion` / `streaming` → `common-*`，禁止反向依赖。
- 本模块会被 shade 进作业 jar，只允许轻量依赖。
- 构建：在项目根执行 `mvn -pl common/common-core,common/common-model -am package`。
