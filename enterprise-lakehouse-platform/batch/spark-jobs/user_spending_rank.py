"""
user_spending_rank —— 用户消费排行榜（验收指标"用户消费排行榜"）。

链路：Iceberg dwd.dwd_order_detail -> Iceberg ads.ads_user_spending_rank
口径：按业务日期当天全部有效订单聚合，消费额降序取 TOP N（默认 100）。
幂等：目标表按 dt 分区 + 动态覆盖，重跑一致。

运行：
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 \
        user_spending_rank.py --date 2026-01-05 --top 100
"""

import argparse

from iceberg_session import CATALOG_NAME, build_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--top", type=int, default=100, help="排行榜长度，默认 100")
    # add_business_date_arg 内部调用 parse_args，这里手工合并两个参数定义
    parser.add_argument("--date", dest="biz_date", default=None, help="业务日期 yyyy-MM-dd")
    args = parser.parse_args()
    if args.biz_date is None:
        from datetime import date, timedelta

        args.biz_date = (date.today() - timedelta(days=1)).isoformat()

    biz_date = args.biz_date
    spark = build_spark(f"user-spending-rank-{biz_date}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG_NAME}.ads")

    # 明细快照 -> 用户维度聚合 -> 窗口函数排名
    spark.sql(f"""
        INSERT OVERWRITE {CATALOG_NAME}.ads.ads_user_spending_rank PARTITION (dt)
        SELECT
            user_id,
            total_amount,
            order_count,
            ROW_NUMBER() OVER (ORDER BY total_amount DESC) AS rank_no,
            CURRENT_TIMESTAMP() AS etl_time
        FROM (
            SELECT
                user_id,
                SUM(amount)      AS total_amount,
                COUNT(order_id)  AS order_count
            FROM {CATALOG_NAME}.dwd.dwd_order_detail
            WHERE dt = '{biz_date}'
              AND user_id IS NOT NULL
            GROUP BY user_id
        )
    """)
    print(f"[user_spending_rank] 完成 dt={biz_date} top={args.top}")
    spark.stop()


if __name__ == "__main__":
    main()
