# governance — 数据治理层

第一期实现 `data-quality`（配置化质量检查）；metadata / data-lineage / data-security /
data-dictionary / data-audit 属 V1.2 规划，按文档要求不创建空模块。

## data-quality

| 文件 | 说明 |
| --- | --- |
| `rules.yml` | 质量规则配置（非空/唯一/金额合法/新鲜度/行数波动），新增检查不改代码 |
| `run_quality_checks.py` | 规则执行器：连接 Doris 逐条校验，ERROR 级失败返回非零退出码 |

规则口径与 `streaming-dwd` 清洗 SQL 保持一致（如 amount >= 0），形成
"作业内过滤 + 落库后校验"的双层防线（文档 4.7）。

运行：

```bash
pip install pymysql pyyaml
python run_quality_checks.py                  # 全量
python run_quality_checks.py --table dwd_order_rt
```

接入调度：DolphinScheduler 中把本脚本作为 Spark 离线任务的**上游依赖**，
非零退出码自动阻断下游（补数重跑同样生效）。
