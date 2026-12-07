from dataclasses import dataclass, field
from datetime import date

import duckdb
import polars as pl

from merz_cli.config import Config

from .db import table_exists
from .utils import (
    fiscal_year_end,
    fiscal_year_start,
    parse_data_period,
    semester_end_date,
    semester_start_date,
)


@dataclass
class PipelineState:
    db: duckdb.DuckDBPyConnection
    config: Config
    sales_date: date
    roster_date: date
    adjustments_date: date
    sales_through: date
    data_period: str = field(init=False)
    semester_start: date = field(init=False)
    semester_end: date = field(init=False)
    fy_start: date = field(init=False)
    fy_end: date = field(init=False)
    tables: dict[str, pl.DataFrame] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.data_period = parse_data_period(self.roster_date)
        self.semester_start = semester_start_date(self.roster_date)
        self.semester_end = semester_end_date(self.roster_date)
        self.fy_start = fiscal_year_start(self.roster_date)
        self.fy_end = fiscal_year_end(self.roster_date)

    @property
    def is_semester_end(self) -> bool:
        return self.roster_date == self.semester_end

    @property
    def semester_month_num(self) -> int:
        return ((self.roster_date.month - 1) % 6) + 1

    @property
    def semester_days(self) -> int:
        return (self.semester_end - self.semester_start).days + 1

    def has_source(self, table_name: str) -> bool:
        return table_name in self.tables or table_exists(self.db, table_name)

    def source(self, table_name: str) -> pl.DataFrame:
        if table_name in self.tables:
            return self.tables[table_name]
        return self.db.table(table_name).pl()

    def register(self, table_name: str, df: pl.DataFrame) -> pl.DataFrame:
        self.tables[table_name] = df
        self.db.register("_tmp_state_df", df)
        try:
            self.db.execute(
                f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM _tmp_state_df;"
            )
        finally:
            self.db.unregister("_tmp_state_df")
        return df

    def get(self, table_name: str) -> pl.DataFrame:
        if table_name in self.tables:
            return self.tables[table_name]
        if table_exists(self.db, table_name):
            df = self.db.table(table_name).pl()
            self.tables[table_name] = df
            return df
        raise KeyError(f"Table '{table_name}' not found in pipeline state or DuckDB")
