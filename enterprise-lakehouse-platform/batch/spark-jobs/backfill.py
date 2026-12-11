"""
backfill —— 历史数据重算（文档 4.3 功能 7：执行历史数据重算 / 补数）。

用法：
    python backfill.py --start 2026-01-01 --end 2026-01-31
    # 或 DolphinScheduler 传参：--start ${start} --end ${end}

实现方式：逐日调用各离线任务的 main（同进程内以子进程方式执行，
保证每个业务日期独立成功/失败，失败可从断点日期继续补数——
因为所有下游任务都是"按分区幂等覆盖"，重跑安全）。
"""

import argparse
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

# 补数依赖的任务清单（顺序即依赖顺序：先维度，再汇总/排行）
JOBS = [
    "sync_dims.py",
    "daily_sales.py",
    "user_spending_rank.py",
    "product_top.py",
    "region_sales.py",
]


def daterange(start: date, end: date):
    """生成 [start, end] 闭区间的逐日序列。"""
    day = start
    while day <= end:
        yield day.isoformat()
        day += timedelta(days=1)


def main() -> None:
    parser = argparse.ArgumentParser(description="离线任务批量补数")
    parser.add_argument("--start", required=True, help="起始业务日期 yyyy-MM-dd")
    parser.add_argument("--end", required=True, help="结束业务日期 yyyy-MM-dd")
    parser.add_argument("--jobs", nargs="*", default=JOBS, help="要执行的任务脚本，默认全部")
    args = parser.parse_args()

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)
    if start > end:
        sys.exit("--start 不能晚于 --end")

    here = Path(__file__).parent
    for biz_date in daterange(start, end):
        print(f"\n===== 补数业务日期: {biz_date} =====")
        for job in args.jobs:
            cmd = [sys.executable, str(here / job), "--date", biz_date]
            print(f"$ {' '.join(cmd)}")
            result = subprocess.run(cmd, cwd=here)
            if result.returncode != 0:
                # 快速失败：报告断点日期，修复后从该日期继续即可（分区幂等保证安全）
                sys.exit(f"[backfill] 任务 {job} 在业务日期 {biz_date} 失败，"
                         f"修复后从 --start {biz_date} 继续补数")
    print(f"\n[backfill] {args.start} ~ {args.end} 全部完成")


if __name__ == "__main__":
    main()
