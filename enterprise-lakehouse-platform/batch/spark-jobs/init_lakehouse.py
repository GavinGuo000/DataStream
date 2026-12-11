"""
init_lakehouse —— 执行 sql/iceberg/01_create_tables.sql 初始化湖仓表结构。

设计说明（文档 4.4：表结构管理配置化）：
    * DDL 唯一事实来源是 SQL 文件（可评审、可留档），本脚本只是执行器；
    * 全部语句 IF NOT EXISTS，重复执行安全（文档第 6 节：可重复执行）。

运行：
    python init_lakehouse.py
    # 或 spark-submit --packages ... init_lakehouse.py
"""

from pathlib import Path

from iceberg_session import build_spark

DDL_FILE = Path(__file__).resolve().parents[2] / "sql" / "iceberg" / "01_create_tables.sql"


def split_statements(text: str):
    """
    按分号切分 DDL 语句，跳过整行注释。
    与 Java 侧 SqlTemplates 保持同一约定（SQL 文件内不允许语句体含分号）。
    """
    statements, current = [], []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        current.append(line)
        if stripped.endswith(";"):
            statements.append("\n".join(current).strip().rstrip(";"))
            current = []
    if current:
        raise ValueError("DDL 文件末尾存在未以分号结束的语句")
    return statements


def main() -> None:
    if not DDL_FILE.exists():
        raise FileNotFoundError(f"找不到建表脚本: {DDL_FILE}")
    spark = build_spark("init-lakehouse")
    statements = split_statements(DDL_FILE.read_text(encoding="utf-8"))
    for i, stmt in enumerate(statements, 1):
        head = stmt.splitlines()[0][:80]
        print(f"[init_lakehouse] ({i}/{len(statements)}) {head} ...")
        spark.sql(stmt)
    print("[init_lakehouse] Iceberg 库表初始化完成")
    spark.stop()


if __name__ == "__main__":
    main()
