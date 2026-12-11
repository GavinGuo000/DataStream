"""
product_top —— 商品销售排行榜（验收指标"商品销售排行榜"）。

链路：Iceberg dwd.dwd_order_detail JOIN dim.dim_product -> ads.ads_product_sales_rank
口径：当日各商品销量（件数）与销售额，销售额降序排名。
说明：维度表关联演示星型模型用法；dim_product 由 lakehouse/init 脚本从 MySQL 同步生成。

运行：
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 \
        product_top.py --date 2026-01-05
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
    spark = build_spark(f"product-top-{biz_date}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG_NAME}.ads")

    spark.sql(f"""
        INSERT OVERWRITE {CATALOG_NAME}.ads.ads_product_sales_rank PARTITION (dt)
        SELECT
            s.product_id,
            p.product_name,
            p.category,
            s.sales_qty,
            s.sales_amount,
            ROW_NUMBER() OVER (ORDER BY s.sales_amount DESC) AS rank_no,
            CURRENT_TIMESTAMP() AS etl_time
        FROM (
            SELECT
                product_id,
                SUM(quantity) AS sales_qty,
                SUM(amount)   AS sales_amount
            FROM {CATALOG_NAME}.dwd.dwd_order_detail
            WHERE dt = '{biz_date}'
              AND product_id IS NOT NULL
            GROUP BY product_id
        ) s
        -- LEFT JOIN 维度表：商品维度缺失时排行榜仍保留事实（数据完整性优先）
        LEFT JOIN {CATALOG_NAME}.dim.dim_product p
               ON s.product_id = p.product_id
    """)
    print(f"[product_top] 完成 dt={biz_date}")
    spark.stop()


if __name__ == "__main__":
    main()
