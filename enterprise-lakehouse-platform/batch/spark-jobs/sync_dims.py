"""
sync_dims —— 维度表同步（MySQL 业务库 -> Iceberg DIM 层）。

职责（文档 4.5 DIM）：
    * 从 MySQL 拉取 users / products / regions 全量维度；
    * MERGE 写入 Iceberg dim.dim_user / dim.dim_product / dim.dim_region，
      保留维度历史变化所需的 update_time 字段（第一期不做拉链表，字段已预留）。

为什么维度同步放在批处理而不是流：
    维度表小、变更对分析口径影响可控，T+1 全量 MERGE 最简单可靠；
    需要准实时维度时再扩展 Flink CDC -> Iceberg dim（V2.0 方向）。

运行：
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2,mysql:mysql-connector-java:8.0.33 \
        sync_dims.py
"""

import os

from iceberg_session import CATALOG_NAME, build_spark

# MySQL JDBC 连接（参数来自环境变量，禁止硬编码口令）
MYSQL_URL = "jdbc:mysql://{host}:{port}/{db}?useSSL=false&serverTimezone=Asia/Shanghai"


def _jdbc(table: str):
    """按表构造 JDBC 读取 DataFrame。"""
    spark = build_spark("sync-dims")
    url = MYSQL_URL.format(
        host=os.environ.get("MYSQL_HOST", "localhost"),
        port=os.environ.get("MYSQL_PORT", "3306"),
        db=os.environ.get("MYSQL_DATABASE", "shop"),
    )
    return spark.read.format("jdbc") \
        .option("url", url) \
        .option("dbtable", table) \
        .option("user", _require("MYSQL_USER")) \
        .option("password", _require("MYSQL_PASSWORD")) \
        .option("fetchsize", "10000") \
        .load()


def _require(key: str) -> str:
    value = os.environ.get(key)
    if not value:
        raise RuntimeError(f"缺少环境变量 {key}（见 .env.example）")
    return value


def main() -> None:
    spark = build_spark("sync-dims")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG_NAME}.dim")

    # ------------------------------------------------------------------
    # dim_product：MERGE —— 有则更新属性，无则插入（幂等）
    # ------------------------------------------------------------------
    products = _jdbc("shop.products").createOrReplaceTempView("src_product")
    spark.sql(f"""
        MERGE INTO {CATALOG_NAME}.dim.dim_product t
        USING src_product s ON t.product_id = s.id
        WHEN MATCHED AND t.update_time < s.updated_at THEN UPDATE SET
            t.product_name = s.name,
            t.category     = s.category,
            t.price        = s.price,
            t.update_time  = s.updated_at
        WHEN NOT MATCHED THEN INSERT (
            product_id, product_name, category, price, update_time
        ) VALUES (s.id, s.name, s.category, s.price, s.updated_at)
    """)

    # ------------------------------------------------------------------
    # dim_user：同上口径
    # ------------------------------------------------------------------
    users = _jdbc("shop.users").createOrReplaceTempView("src_user")
    spark.sql(f"""
        MERGE INTO {CATALOG_NAME}.dim.dim_user t
        USING src_user s ON t.user_id = s.id
        WHEN MATCHED AND t.update_time < s.updated_at THEN UPDATE SET
            t.user_name   = s.name,
            t.phone       = s.phone,
            t.city        = s.city,
            t.region_id   = s.region_id,
            t.update_time = s.updated_at
        WHEN NOT MATCHED THEN INSERT (
            user_id, user_name, phone, city, region_id, register_time, update_time
        ) VALUES (s.id, s.name, s.phone, s.city, s.region_id, s.register_time, s.updated_at)
    """)

    # ------------------------------------------------------------------
    # dim_region：小表全量覆盖（地区维度无历史诉求，直接 overwrite）
    # ------------------------------------------------------------------
    regions = _jdbc("shop.regions")
    regions.selectExpr(
        "id AS region_id",
        "name AS region_name",
        "province AS province",
    ).writeTo(f"{CATALOG_NAME}.dim.dim_region").replace()  # 原子替换，读端无中间态

    print("[sync_dims] 维度同步完成: dim_user / dim_product / dim_region")
    spark.stop()


if __name__ == "__main__":
    main()
