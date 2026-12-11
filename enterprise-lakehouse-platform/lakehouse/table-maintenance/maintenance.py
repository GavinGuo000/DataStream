"""
maintenance —— Iceberg 表例行维护（文档 4.4 功能 6/9/10/11）。

Flink 实时 upsert 写入会产生大量小文件与过期快照，长期不维护会导致
查询规划变慢、元数据膨胀。本脚本按表执行三类维护过程（Iceberg 内置 procedure）：

    1. rewrite_data_files  —— 小文件合并（bin-pack，目标 128MB）
    2. expire_snapshots    —— 快照过期清理（保留 7 天，Time Travel 窗口内可回滚）
    3. remove_orphan_files —— 孤儿文件清理（写入失败残留的对象存储文件）

运行（建议由 DolphinScheduler 每日凌晨调度，先于离线计算任务）：
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 \
        maintenance.py --table dwd.dwd_order_detail

注意：remove_orphan_files 有并发写入误删风险，脚本默认只清理 3 天前的孤儿文件。
"""

import argparse
import sys
from pathlib import Path

# 复用 batch/spark-jobs 的统一会话配置（Catalog 配置只维护一处）
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "batch" / "spark-jobs"))
from iceberg_session import CATALOG_NAME, build_spark  # noqa: E402

# 需要例行维护的表（写多读少的表优先）
DEFAULT_TABLES = [
    "dwd.dwd_order_detail",
    "dws.dws_order_daily",
]


def maintain_table(spark, table: str, retain_days: int) -> None:
    full_name = f"{CATALOG_NAME}.{table}"
    print(f"[maintenance] ==== {full_name} ====")

    # 1. 小文件合并：按 128MB 目标大小 bin-pack，输出仍写回原分区
    spark.sql(f"""
        CALL {CATALOG_NAME}.system.rewrite_data_files(
            table => '{full_name}',
            strategy => 'binpack',
            options => map('target-file-size-bytes', '{128 * 1024 * 1024}')
        )
    """)

    # 2. 快照过期：删除超过保留窗口的历史快照及其独占数据文件
    spark.sql(f"""
        CALL {CATALOG_NAME}.system.expire_snapshots(
            table => '{full_name}',
            older_than => TIMESTAMP(DATE_SUB(CURRENT_TIMESTAMP(), {retain_days}))
        )
    """)

    # 3. 孤儿文件清理：只处理 3 天前的文件，避开并发写入窗口
    spark.sql(f"""
        CALL {CATALOG_NAME}.system.remove_orphan_files(
            table => '{full_name}',
            older_than => TIMESTAMP(DATE_SUB(CURRENT_TIMESTAMP(), 3))
        )
    """)

    # 输出维护后的元数据概览，便于观察效果（快照数/文件数）
    spark.sql(f"SELECT * FROM {full_name}$snapshots ORDER BY committed_at DESC LIMIT 5").show()


def main() -> None:
    parser = argparse.ArgumentParser(description="Iceberg 表例行维护")
    parser.add_argument("--table", action="append", default=None,
                        help="指定表（db.table 形式），可重复；默认维护内置清单")
    parser.add_argument("--retain-days", type=int, default=7, help="快照保留天数，默认 7")
    args = parser.parse_args()

    spark = build_spark("iceberg-table-maintenance")
    for table in args.table or DEFAULT_TABLES:
        maintain_table(spark, table, args.retain_days)
    spark.stop()
    print("[maintenance] 全部完成")


if __name__ == "__main__":
    main()
