"""
run_quality_checks —— 配置化数据质量检查执行器（文档 4.7 / 第 9 节）。

设计：
    * 规则全部来自 rules.yml（配置化，新增检查不改代码）；
    * 执行目标为 Doris（FE 9030 MySQL 协议），SQL 由规则类型模板生成；
    * 输出：逐条规则 PASS/FAIL + 明细指标，退出码非 0 表示存在 ERROR 级失败
      —— 便于 DolphinScheduler 把质量检查作为下游任务的阻断依赖。

运行：
    pip install pymysql pyyaml
    python run_quality_checks.py            # 全量执行
    python run_quality_checks.py --table dwd_order_rt   # 只查某张表
"""

import argparse
import sys
from datetime import datetime
from pathlib import Path

import pymysql
import yaml

RULES_FILE = Path(__file__).parent / "rules.yml"


def connect_doris():
    """Doris 连接参数全部来自环境变量（文档第 7 节）。"""
    import os

    return pymysql.connect(
        host=os.environ.get("DORIS_HOST", "localhost"),
        port=int(os.environ.get("DORIS_QUERY_PORT", "9030")),
        user=os.environ.get("DORIS_USERNAME", "root"),
        password=os.environ.get("DORIS_PASSWORD", ""),
        database=os.environ.get("DORIS_DATABASE", "analytics"),
        cursorclass=pymysql.cursors.DictCursor,
    )


# ---------------------------------------------------------------------------
# 各规则类型的 SQL 生成 + 判定逻辑（策略表：type -> handler）
# ---------------------------------------------------------------------------

def check_not_null(cur, rule):
    """非空检查：统计空值行数，要求为 0。"""
    cur.execute(
        f"SELECT COUNT(*) AS total, SUM(CASE WHEN `{rule['column']}` IS NULL THEN 1 ELSE 0 END) AS nulls "
        f"FROM `{rule['table']}`"
    )
    row = cur.fetchone()
    passed = (row["nulls"] or 0) == 0
    return passed, f"总行数={row['total']}, 空值={row['nulls']}"


def check_unique(cur, rule):
    """主键唯一性：分组计数最大值必须 <= 1。"""
    cur.execute(
        f"SELECT MAX(cnt) AS max_dup FROM ("
        f"  SELECT `{rule['column']}`, COUNT(*) AS cnt FROM `{rule['table']}` "
        f"  GROUP BY `{rule['column']}`) t"
    )
    row = cur.fetchone()
    max_dup = row["max_dup"] or 0
    return max_dup <= 1, f"最大重复次数={max_dup}"


def check_range(cur, rule):
    """数值合法性：越界行数必须为 0。"""
    cond = f"`{rule['column']}` < {rule['min']}"
    if rule.get("max") is not None:
        cond += f" OR `{rule['column']}` > {rule['max']}"
    cur.execute(
        f"SELECT SUM(CASE WHEN {cond} THEN 1 ELSE 0 END) AS bad "
        f"FROM `{rule['table']}` WHERE `{rule['column']}` IS NOT NULL"
    )
    bad = cur.fetchone()["bad"] or 0
    return bad == 0, f"越界行数={bad}"


def check_freshness(cur, rule):
    """数据延迟检查：最新事件时间距今不超过阈值分钟数。"""
    cur.execute(f"SELECT MAX(`{rule['column']}`) AS latest FROM `{rule['table']}`")
    latest = cur.fetchone()["latest"]
    if latest is None:
        return False, "表为空，无法评估新鲜度"
    lag_minutes = (datetime.now() - latest).total_seconds() / 60
    limit = rule.get("max_lag_minutes", 60)
    return lag_minutes <= limit, f"延迟={lag_minutes:.1f} 分钟 (阈值 {limit})"


def check_row_count(cur, rule):
    """数据量波动：当日行数与前一日对比，波动率超阈值告警。"""
    cur.execute(
        f"SELECT dt, COUNT(*) AS cnt FROM `{rule['table']}` "
        f"GROUP BY dt ORDER BY dt DESC LIMIT 2"
    )
    rows = cur.fetchall()
    if len(rows) < 2:
        return True, "历史分区不足 2 天，跳过波动检查"
    today, yesterday = rows[0]["cnt"], rows[1]["cnt"]
    if yesterday == 0:
        return True, "前一日为 0 行，跳过波动检查"
    fluctuation = abs(today - yesterday) / yesterday
    limit = rule.get("max_fluctuation", 0.8)
    return fluctuation <= limit, f"波动率={fluctuation:.2%} (阈值 {limit:.0%})"


HANDLERS = {
    "not_null": check_not_null,
    "unique": check_unique,
    "range": check_range,
    "freshness": check_freshness,
    "row_count": check_row_count,
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", default=None, help="只执行指定表的规则")
    args = parser.parse_args()

    rules = yaml.safe_load(RULES_FILE.read_text(encoding="utf-8"))["rules"]
    conn = connect_doris()
    failed_errors = 0

    print(f"===== 数据质量检查 @ {datetime.now():%F %T} =====")
    with conn.cursor() as cur:
        for rule in rules:
            if not rule.get("enabled", True):
                continue
            if args.table and rule["table"] != args.table:
                continue
            handler = HANDLERS.get(rule["type"])
            if handler is None:
                print(f"[SKIP] 未知规则类型: {rule}")
                continue
            try:
                passed, detail = handler(cur, rule)
            except Exception as e:  # 单条规则失败不阻断其余检查
                passed, detail = False, f"执行异常: {e}"
            status = "PASS" if passed else "FAIL"
            print(f"[{status}] ({rule['severity']}) {rule['name']}: {detail}")
            if not passed and rule["severity"] == "ERROR":
                failed_errors += 1
    conn.close()

    print(f"===== 完成：ERROR 级失败 {failed_errors} 条 =====")
    # ERROR 级失败 => 非零退出码，供调度系统阻断下游任务
    sys.exit(1 if failed_errors else 0)


if __name__ == "__main__":
    main()
