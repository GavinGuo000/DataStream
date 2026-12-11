"""
region_sales —— 各地区销售额（验收指标"各地区销售额"）。

链路：Iceberg dwd.dwd_order_detail JOIN dim.dim_region -> ads.ads_region_sales
运行：
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 \
        region_sales.py --date 2026-01-05
"""

import argparse

from iceberg_session import CATALOG_NAME, build_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", dest="biz_date", default=None, help="业务日期 yyyy-MM-dd")
    args = parser.parse_args()
    if args.biz_date is None:
        from datetime import date, timedelta

        args.biz_date = (date.today() - timedelta(days=1)).isoformat()

    biz_date = args.biz_date
    spark = build_spark(f"region-sales-{biz_date}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG_NAME}.ads")

    spark.sql(f"""
        INSERT OVERWRITE {CATALOG_NAME}.ads.ads_region_sales PARTITION (dt)
        SELECT
            f.region_id,
            r.region_name,
            f.order_count,
            f.total_amount,
            CURRENT_TIMESTAMP() AS etl_time
        FROM (
            SELECT
                region_id,
                COUNT(order_id) AS order_count,
                SUM(amount)     AS total_amount
            FROM {CATALOG_NAME}.dwd.dwd_order_detail
            WHERE dt = '{biz_date}'
            GROUP BY region_id
        ) f
        LEFT JOIN {CATALOG_NAME}.dim.dim_region r ON f.region_id = r.region_id
    """)
    print(f"[region_sales] 完成 dt={biz_date}")
    spark.stop()


if __name__ == "__main__":
    main()
