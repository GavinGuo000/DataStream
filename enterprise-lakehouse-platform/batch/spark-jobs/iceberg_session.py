"""
iceberg_session —— PySpark 会话与 Iceberg Catalog 统一构建入口。

所有离线任务共用本模块，保证：
  1. Iceberg Catalog 配置只写一处（JDBC Catalog + MinIO/S3，全部来自环境变量，
     对应文档第 7 节"禁止硬编码"）；
  2. 分区动态覆盖写入模式统一开启 —— 这是"任务可重复执行、重跑不重复写入"
     （文档 4.3 / 第 6 节）的关键：INSERT OVERWRITE 只覆盖本次涉及的分区。

环境变量约定见根目录 .env.example：
  ICEBERG_CATALOG_URI / ICEBERG_CATALOG_USER / ICEBERG_CATALOG_PASSWORD
  ICEBERG_WAREHOUSE / ICEBERG_S3_ENDPOINT / MINIO_ACCESS_KEY / MINIO_SECRET_KEY
"""

import os
import sys

from pyspark.sql import SparkSession

# 与父 POM 锁定的版本一致：Iceberg 1.5.2 + Spark 3.5（提交时 --packages 自动拉取）
ICEBERG_SPARK_RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"
ICEBERG_AWS_BUNDLE = "org.apache.iceberg:iceberg-aws-bundle:1.5.2"

CATALOG_NAME = os.environ.get("ICEBERG_CATALOG_NAME", "lakehouse")


def _require(key: str) -> str:
    """读取必填环境变量，缺失时给出可操作的报错（快速失败原则）。"""
    value = os.environ.get(key)
    if not value:
        raise RuntimeError(f"缺少环境变量 {key}，请参考 .env.example 配置后重试")
    return value


def build_spark(app_name: str) -> SparkSession:
    """
    构建接入 Iceberg 湖仓的 SparkSession。

    说明：本地运行需先 pip install -r requirements.txt 并安装 Spark 3.5.x；
    集群运行通过 spark-submit 提交，--packages 参数由本模块常量提示（见各任务 main）。
    """
    builder = (
        SparkSession.builder.appName(app_name)
        # ---- Iceberg Catalog 注册（配置抽象：改 type 即可切 hive/rest）----
        .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.type", os.environ.get("ICEBERG_CATALOG_TYPE", "jdbc"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}.uri", _require("ICEBERG_CATALOG_URI"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", _require("ICEBERG_WAREHOUSE"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}.users", _require("ICEBERG_CATALOG_USER"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}.password", _require("ICEBERG_CATALOG_PASSWORD"))
        # ---- S3FileIO：本地指向 MinIO，生产换 OSS/S3 endpoint 即可 ----
        .config(f"spark.sql.catalog.{CATALOG_NAME}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.endpoint", _require("ICEBERG_S3_ENDPOINT"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.access-key-id", _require("MINIO_ACCESS_KEY"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.secret-access-key", _require("MINIO_SECRET_KEY"))
        .config(f"spark.sql.catalog.{CATALOG_NAME}.client.region", "us-east-1")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.s3.path-style-access", "true")
        # ---- 重跑幂等的关键：动态分区覆盖 ----
        # 静态 overwrite 会清全表；dynamic 只覆盖 SELECT 结果中出现的 dt 分区
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "Asia/Shanghai")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    )
    # 本地模式（未显式指定 master）时给一个可用默认值，方便 IDE 直接跑
    if "spark.master" not in "".join(sys.argv):
        builder = builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
    return builder.getOrCreate()


def add_business_date_arg(parser, default=None):
    """
    统一解析 --date 业务日期参数（文档 4.3：所有批任务应支持指定业务日期）。

    支持 ${bizdate} 风格的 DolphinScheduler 传参：--date 2026-01-05；
    缺省为昨天（T+1 离线口径）。
    """
    parser.add_argument(
        "--date",
        dest="biz_date",
        default=default,
        help="业务日期 yyyy-MM-dd，缺省为昨天",
    )
    args = parser.parse_args()
    if args.biz_date is None:
        from datetime import date, timedelta

        args.biz_date = (date.today() - timedelta(days=1)).isoformat()
    return args
