"""Reconciliation harness for comparing local engine outputs vs SQL Server Valid* tables."""

from __future__ import annotations

from dataclasses import dataclass, field

import polars as pl

from .state import PipelineState


@dataclass
class ColumnDiff:
    column: str
    mismatch_count: int
    max_abs_diff: float
    sample_diffs: pl.DataFrame


@dataclass
class TableReconciliation:
    table_name: str
    local_rows: int
    sql_rows: int
    missing_in_local: int
    extra_in_local: int
    column_diffs: list[ColumnDiff] = field(default_factory=list)

    @property
    def is_clean(self) -> bool:
        return (
            self.missing_in_local == 0
            and self.extra_in_local == 0
            and all(cd.mismatch_count == 0 for cd in self.column_diffs)
        )


def reconcile_table(
    table_name: str,
    local_df: pl.DataFrame,
    sql_df: pl.DataFrame,
    key_cols: list[str],
    compare_cols: dict[str, float],
    max_samples: int = 5,
) -> TableReconciliation:
    """Compare two DataFrames on key_cols across numeric compare_cols with per-col tolerances."""
    # Normalize key columns to string/date matching
    loc = local_df.clone()
    ref = sql_df.clone()
    for k in key_cols:
        if loc.schema.get(k) != ref.schema.get(k):
            loc = loc.with_columns(pl.col(k).cast(pl.String))
            ref = ref.with_columns(pl.col(k).cast(pl.String))

    missing_in_local = ref.join(loc.select(key_cols), on=key_cols, how="anti").height
    extra_in_local = loc.join(ref.select(key_cols), on=key_cols, how="anti").height

    joined = loc.join(ref, on=key_cols, how="inner", suffix="_sql")

    col_diffs: list[ColumnDiff] = []
    for col, tol in compare_cols.items():
        sql_col = f"{col}_sql"
        if col not in joined.columns or sql_col not in joined.columns:
            continue
        both_null = pl.col(col).is_null() & pl.col(sql_col).is_null()
        one_null = pl.col(col).is_null() ^ pl.col(sql_col).is_null()
        diff_df = (
            joined.with_columns(
                pl.when(both_null)
                .then(pl.lit(0.0))
                .when(one_null)
                .then(pl.lit(float("inf")))
                .otherwise(
                    (
                        pl.col(col).cast(pl.Float64)
                        - pl.col(sql_col).cast(pl.Float64)
                    ).abs()
                )
                .alias("_abs_diff")
            )
            .filter(pl.col("_abs_diff") > tol)
            .sort("_abs_diff", descending=True)
        )
        max_diff = float(diff_df["_abs_diff"].max()) if diff_df.height > 0 else 0.0
        col_diffs.append(
            ColumnDiff(
                column=col,
                mismatch_count=diff_df.height,
                max_abs_diff=max_diff,
                sample_diffs=diff_df.select([*key_cols, col, sql_col, "_abs_diff"]).head(
                    max_samples
                ),
            )
        )

    return TableReconciliation(
        table_name=table_name,
        local_rows=local_df.height,
        sql_rows=sql_df.height,
        missing_in_local=missing_in_local,
        extra_in_local=extra_in_local,
        column_diffs=col_diffs,
    )


DEFAULT_RECONCILE_SPECS: dict[str, dict] = {
    "ValidDrawPayout": {
        "keys": ["TerritoryID", "EE ID", "DrawMonth"],
        "cols": {
            "CumulativeSales": 0.01,
            "Goal": 0.01,
            "Attainment": 0.001,
            "DrawPay": 0.01,
            "BonusPay": 0.01,
            "IntervalPay": 0.01,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}' AND AdjustmentsDataDate = '{ad}'",
    },
    "ValidCurvePayout": {
        "keys": ["TerritoryID", "EE ID"],
        "cols": {
            "Sales": 0.01,
            "Goal": 0.01,
            "Attainment": 0.001,
            "RawPayPercent": 0.001,
            "PayPercent": 0.001,
            "TargetPay": 0.01,
            "MultiplierPayout": 0.01,
            "Payout": 0.01,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}'",
    },
    "ValidEligDrawPayout": {
        "keys": ["TerritoryID", "EE ID", "DrawMonth"],
        "cols": {
            "LOAEligibility": 0.001,
            "LOAStipend": 0.01,
            "HireEligibility": 0.001,
            "Eligibility": 0.001,
            "EligDrawPay": 0.01,
            "EligBonusPay": 0.01,
            "EligIntervalPay": 0.01,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}' AND AdjustmentsDataDate = '{ad}'",
    },
    "ValidEligCurvePayout": {
        "keys": ["EE ID"],
        "cols": {
            "Eligibility": 0.001,
            "Payout": 0.01,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}'",
    },
    "ValidCatchUpPayout": {
        "keys": ["TerritoryID", "EE ID", "DrawMonth"],
        "cols": {
            "Eligibility": 0.001,
            "EligDrawPay": 0.01,
            "LandCatchUpPay": 0.01,
            "CatchUpPay": 0.01,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}' AND AdjustmentsDataDate = '{ad}'",
    },
    "ValidConsistency": {
        "keys": ["TerritoryID", "EE ID"],
        "cols": {
            "Attainment": 0.001,
            "Multiplier": 0.001,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}'",
    },
    "ValidPresidentsClub": {
        "keys": ["TerritoryID", "EE ID"],
        "cols": {
            "Eligibility": 0.0,
            "Volume": 0.01,
            "Goal": 0.01,
            "Attainment": 0.001,
            "VolumeRank": 0.0,
            "AttainmentRank": 0.0,
            "Score": 0.05,
            "Rank": 0.0,
            "Qualify": 0.0,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}'",
    },
    "ValidRookieOfTheYear": {
        "keys": ["TerritoryID", "EE ID"],
        "cols": {
            "Eligibility": 0.0,
            "Volume": 0.01,
            "Goal": 0.01,
            "Attainment": 0.001,
            "VolumeRank": 0.0,
            "AttainmentRank": 0.0,
            "Score": 0.05,
            "Rank": 0.0,
            "Qualify": 0.0,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}'",
    },
    "ValidInlinePromotion": {
        "keys": ["TerritoryID", "EE ID"],
        "cols": {
            "Points": 0.0,
        },
        "where": "DataPeriod = '{dp}' AND DataDate = '{sd}' AND RosterDataDate = '{rd}'",
    },
}


def reconcile_against_sql(
    state: PipelineState,
    db_read_uri: str,
    tables: list[str] | None = None,
) -> list[TableReconciliation]:
    """Pull matching Valid* slices from SQL Server and diff against local PipelineState."""
    target_tables = tables if tables is not None else list(DEFAULT_RECONCILE_SPECS.keys())
    results: list[TableReconciliation] = []

    for tbl in target_tables:
        if tbl not in DEFAULT_RECONCILE_SPECS or not state.has_source(tbl):
            continue
        spec = DEFAULT_RECONCILE_SPECS[tbl]
        where = spec["where"].format(
            dp=state.data_period,
            sd=state.sales_date.isoformat(),
            rd=state.roster_date.isoformat(),
            ad=state.adjustments_date.isoformat(),
        )
        sql_df = pl.read_database_uri(f"SELECT * FROM {tbl} WHERE {where}", db_read_uri)
        rec = reconcile_table(
            table_name=tbl,
            local_df=state.get(tbl),
            sql_df=sql_df,
            key_cols=spec["keys"],
            compare_cols=spec["cols"],
        )
        results.append(rec)

    return results


def print_reconciliation_report(results: list[TableReconciliation]) -> None:
    """Print a concise human-readable reconciliation summary."""
    print("\n=== SQL Server Reconciliation Report ===")
    for rec in results:
        status = "PASS" if rec.is_clean else "DIFF"
        print(
            f"[{status}] {rec.table_name:32s} "
            f"local={rec.local_rows:4d} sql={rec.sql_rows:4d} "
            f"missing={rec.missing_in_local} extra={rec.extra_in_local}"
        )
        for cd in rec.column_diffs:
            if cd.mismatch_count > 0:
                print(
                    f"       - {cd.column:20s}: {cd.mismatch_count} rows > tol "
                    f"(max diff = {cd.max_abs_diff:.4f})"
                )
                print(cd.sample_diffs)
