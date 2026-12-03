from pathlib import Path

import duckdb
from console_animation import animate

DB_NAME = "itmpdm"


def get_db() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(f":memory:{DB_NAME}")


@animate(
    spinner="⠋⠙⠚⠞⠖⠦⠴⠲⠳⠓",
    interval=0.1,
    start="Building calc db...",
)
def db_add_sources(db: duckdb.DuckDBPyConnection, table_sources: dict[str, Path]) -> duckdb.DuckDBPyConnection:
    for tn, fp in table_sources.items():
        stmt = (
            f"CREATE OR REPLACE TABLE {tn} AS\n"
            "SELECT *\n"
            f"FROM read_parquet('{fp}')"
        )
        db.execute(stmt)
    return db


def table_exists(db: duckdb.DuckDBPyConnection, table_name: str) -> bool:
    table_exists_results = db.sql(f"""
        SELECT 1 FROM information_schema.tables 
        WHERE table_name = '{table_name}';
    """).fetchall()
    return len(table_exists_results) == 0
