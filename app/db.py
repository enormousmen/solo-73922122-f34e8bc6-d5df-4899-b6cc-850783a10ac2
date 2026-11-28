"""数据库连接池与库结构自检。"""
import os
from pathlib import Path

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

# Compose 里通过环境变量注入；缺省值与 docker-compose.yml 中 db 服务一致
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://app:app@db:5432/waybills",
)

pool = ConnectionPool(
    DATABASE_URL,
    min_size=2,
    max_size=24,          # 并发演练时让足够多的请求真正并行打到数据库
    timeout=30,
    kwargs={"autocommit": False, "row_factory": dict_row},
)


def ensure_schema() -> None:
    """应用启动时执行 schema.sql（幂等 DDL），保证空库可直接运行。"""
    sql = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
    # schema.sql 只含简单 DDL/DML，按分号切分逐条执行（psycopg3 一次 execute 只接受单条语句）
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    with pool.connection() as conn:
        for stmt in statements:
            conn.execute(stmt)
        conn.commit()
