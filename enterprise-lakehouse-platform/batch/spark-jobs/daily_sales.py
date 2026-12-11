"""
daily_sales —— 每日销售汇总（离线 DWS/ADS 链路，文档 14 节验收流程第 6~8 步）。

链路：
    Iceberg dwd.dwd_order_detail（订单快照口径，主键去重后的权威明细）
        │  按 dt 分区过滤（只算指定业务日期，支持重跑）
        ▼
    Iceberg dws.dws_order_daily   （每日订单量/销售额/客单价 —— 公共汇总层）
    Iceberg ads.ads_daily_sales   （面向报表的应用层，Doris 从这里同步给 BI）

幂等性：
    目标表按 dt 分区 + 动态分区覆盖（partitionOverwriteMode=dynamic），
    同一业务日期重跑 N 次结果一致，不会重复写入（文档 4.3 / 第 6 节）。

运行（本地，需已 pip install -r ../requirements.txt 并安装 Spark 3.5）：
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 \
        daily_sales.py --date 2026-01-05
"""

import argparse

from iceberg_session import CATALOG_NAME, add_business_date_arg, build_spark


def main() -> None:
    args = add_business_date_arg(argparse.ArgumentParser())
    biz_date = args.biz_date
    spark = build_spark(f"daily-sales-{biz_date}")

    dwd = f"{CATALOG_NAME}.dwd.dwd_order_detail"
    dws = f"{CATALOG_NAME}.dws.dws_order_daily"
    ads = f"{CATALOG_NAME}.ads.ads_daily_sales"

    # 保证目标库存在（幂等）
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG_NAME}.dws")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG_NAME}.ads")

    # ------------------------------------------------------------------
    # 1. 读取指定业务日期的明细分区（分区裁剪，避免全表扫描）
    #    dwd 是 Iceberg 主键表，读取即最新快照，天然去重
    # ------------------------------------------------------------------
    (
        spark.table(dwd)
        .where(f"dt = '{biz_date}'")
        .createOrReplaceTempView("orders")
    )

    # 空数据保护：当日无订单时不写入，避免覆盖出空分区干扰对账（文档 2.3 补充要求）
    order_count = spark.table("orders").count()
    print(f"[daily_sales] biz_date={biz_date} source_rows={order_count}")
    if order_count == 0:
        print(f"[daily_sales] 业务日期 {biz_date} 无明细数据，跳过写入")
        spark.stop()
        return

    # ------------------------------------------------------------------
    # 2. 每日汇总指标（公共指标口径在此统一，供 DWS/ADS 复用）
    #    - total_sales : 销售总额
    #    - order_count : 订单数（明细已按订单主键去重）
    #    - paid_amount : 已支付口径金额（统一业务口径示例）
    #    - avg_order_value: 客单价
    # ------------------------------------------------------------------
    summary_sql = f"""
        SELECT
            '{biz_date}'                          AS dt,
            COUNT(DISTINCT order_id)              AS order_count,
            SUM(amount)                           AS total_sales,
            SUM(CASE WHEN status = 'PAID' THEN amount ELSE 0 END) AS paid_amount,
            ROUND(SUM(amount) / COUNT(DISTINCT order_id), 2)      AS avg_order_value,
            COUNT(DISTINCT user_id)               AS buyer_count,
            CURRENT_TIMESTAMP()                   AS etl_time
        FROM orders
    """
    summary = spark.sql(summary_sql)
    summary.createOrReplaceTempView("daily_summary")

    # ------------------------------------------------------------------
    # 3. 写入 Iceberg DWS / ADS（动态分区覆盖 => 重跑幂等）
    # ------------------------------------------------------------------
    spark.sql(f"""
        INSERT OVERWRITE {dws} PARTITION (dt)
        SELECT dt, order_count, total_sales, paid_amount, avg_order_value, buyer_count, etl_time
        FROM daily_summary
    """)

    # ADS 面向报表：追加业务可读字段，直接供 Doris / BI 消费
    spark.sql(f"""
        INSERT OVERWRITE {ads} PARTITION (dt)
        SELECT
            dt,
            order_count,
            total_sales,
            paid_amount,
            avg_order_value,
            buyer_count,
            etl_time
        FROM daily_summary
    """)

    print(f"[daily_sales] 写入完成: {dws} / {ads} (dt={biz_date})")
    spark.stop()


if __name__ == "__main__":
    main()
