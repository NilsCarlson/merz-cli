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
