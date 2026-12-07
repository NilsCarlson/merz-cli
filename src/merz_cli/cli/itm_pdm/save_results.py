"""Output writers for ITM/PDM calculation results (Excel, DuckDB, Parquet, SQL Server)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import polars as pl
from xlsxwriter import Workbook

from merz_cli.engine.itm_pdm.db import export_tables_to_duckdb
from merz_cli.engine.itm_pdm.state import PipelineState
from merz_cli.utils import parse_fiscal_semester, parse_fiscal_year

SQL_WRITEBACK_TABLES: list[tuple[str, str]] = [
    ("ValidDrawPayout", "ITMPDM_DrawPayout"),
    ("ValidCurvePayout", "ITMPDM_CurvePayout"),
    ("ValidEligDrawPayout", "ITMPDM_EligDrawPayout"),
    ("ValidEligCurvePayout", "ITMPDM_EligCurvePayout"),
    ("ValidCatchUpPayout", "ITMPDM_CatchUpPayout"),
    ("ValidConsistency", "ITMPDM_Consistency"),
    ("ValidPresidentsClub", "ITMPDM_PresidentsClub"),
    ("ValidInlinePromotion", "ITMPDM_InlinePromotion"),
    ("ValidIntervalPayoutFormat", "ITMPDM_IntervalPayoutFormat"),
    ("ValidSemesterPayoutFormat", "ITMPDM_SemesterPayoutFormat"),
    ("ValidPresidentsClubFormat", "ITMPDM_PresidentsClubFormat"),
]


def _fiscal_period_prefix(roster_date: date, semester_month_num: int) -> str:
    fy = parse_fiscal_year(roster_date)
    fsem = str(parse_fiscal_semester(roster_date)).lstrip("S")
    return f"FY{fy}S{fsem} - INJ - PDM - M{semester_month_num}"


def get_output_dir(
    roster_date: date,
    write_local: bool = False,
    base_dir: Path | None = None,
) -> Path:
    if write_local:
        return Path.cwd()
    root = (
        base_dir
        if base_dir is not None
        else Path("~/merz/db/itm-pdm").expanduser()
    )
    out_dir = root / roster_date.strftime("%Y-%m") / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    return out_dir


def _excel_column_formats(df: pl.DataFrame) -> dict[str, str]:
    formats: dict[str, str] = {}
    currency_keywords = (
        "sales",
        "goal",
        "payout",
        "payment",
        "kicker",
        "adjustment",
        "achievement",
        "bonus",
    )
    for col in df.columns:
        low = col.lower()
        if "rank" in low or "points" in low:
            formats[col] = "#,##0"
        elif "score" in low:
            formats[col] = "0.0"
        elif "attainment" in low:
            formats[col] = "0.0%"
        elif "eligibility" in low and df.schema.get(col) != pl.String:
            formats[col] = "0.000"
        elif any(k in low for k in currency_keywords):
            formats[col] = "$#,##0.00"
    return formats


def _write_single_excel(
    df: pl.DataFrame,
    sheet_name: str,
    file_path: Path,
    prompt_overwrite: bool = True,
) -> Path | None:
    if file_path.exists() and prompt_overwrite:
        print(f'\n\tFile Path: "{file_path}"')
        confirm = input("\tThe file already exists, overwrite? (y/N): ")
        if confirm.strip().lower() != "y":
            print(f'\tSkipped writing "{file_path.name}".')
            return None

    file_path.parent.mkdir(parents=True, exist_ok=True)
    wb = Workbook(str(file_path))
    df.write_excel(
        workbook=wb,
        worksheet=sheet_name[:30],
        column_formats=_excel_column_formats(df),
        autofit=True,
    )
    wb.close()
    print(f'\tWrote Excel: "{file_path}" ({df.height} rows, {len(df.columns)} cols)')
    return file_path


def save_to_excel(
    state: PipelineState,
    write_local: bool = False,
    output_dir: Path | None = None,
    prompt_overwrite: bool = True,
) -> dict[str, Path | None]:
    """Write separate formatted Payout and PCLUB Excel workbooks."""
    out_dir = (
        output_dir
        if output_dir is not None
        else get_output_dir(
            state.roster_date,
            write_local=write_local,
            base_dir=state.config.paths.itm_pdm_output_dir,
        )
    )
    prefix = _fiscal_period_prefix(state.roster_date, state.semester_month_num)

    payout_table = (
        "ValidSemesterPayoutFormat"
        if state.is_semester_end
        else "ValidIntervalPayoutFormat"
    )
    written: dict[str, Path | None] = {}

    if state.has_source(payout_table):
        payout_path = out_dir / f"{prefix} Payout.xlsx"
        written["Payout"] = _write_single_excel(
            state.get(payout_table),
            sheet_name="Payout",
            file_path=payout_path,
            prompt_overwrite=prompt_overwrite,
        )

    if state.has_source("ValidPresidentsClubFormat"):
        pclub_path = out_dir / f"{prefix} PCLUB.xlsx"
        written["PCLUB"] = _write_single_excel(
            state.get("ValidPresidentsClubFormat"),
            sheet_name="PCLUB",
            file_path=pclub_path,
            prompt_overwrite=prompt_overwrite,
        )

    return written


def save_to_duckdb(
    state: PipelineState,
    write_local: bool = False,
    output_dir: Path | None = None,
) -> Path:
    """Export all pipeline tables to a local DuckDB database file."""
    out_dir = (
        output_dir
        if output_dir is not None
        else get_output_dir(
            state.roster_date,
            write_local=write_local,
            base_dir=state.config.paths.itm_pdm_output_dir,
        )
    )
    db_path = out_dir / f"itm_pdm_{state.roster_date.strftime('%Y%m')}.duckdb"
    export_tables_to_duckdb(state.tables, db_path)
    print(f'\tWrote DuckDB: "{db_path}" ({len(state.tables)} tables)')
    return db_path


def save_to_parquet(
    state: PipelineState,
    write_local: bool = False,
    output_dir: Path | None = None,
) -> Path:
    """Export all pipeline tables as Parquet files."""
    out_dir = (
        output_dir
        if output_dir is not None
        else get_output_dir(
            state.roster_date,
            write_local=write_local,
            base_dir=state.config.paths.itm_pdm_output_dir,
        )
    )
    parquet_dir = out_dir / "parquet"
    parquet_dir.mkdir(parents=True, exist_ok=True)
    for name, df in state.tables.items():
        df.write_parquet(parquet_dir / f"{name}.parquet")
    print(f'\tWrote Parquet files: "{parquet_dir}" ({len(state.tables)} tables)')
    return parquet_dir


def _ask_db_write(df: pl.DataFrame, table_name: str, db_uri: str) -> None:
    print(f"\tWriting table '{table_name}' to database...")
    try:
        nr = df.write_database(
            table_name=table_name, connection=db_uri, if_table_exists="fail"
        )
    except ValueError:
        overwrite = input(
            f"\tTable '{table_name}' already exists. Overwrite it? (y/N): "
        )
        if overwrite.strip().lower() != "y":
            print(f"\t!! Aborted write of table '{table_name}'")
            return
        nr = df.write_database(
            table_name=table_name, connection=db_uri, if_table_exists="replace"
        )
    print(f"\tWrote '{table_name}' ({nr} rows)")


def save_to_database(state: PipelineState, db_uri: str) -> None:
    """Write core and formatted ITM/PDM tables to SQL Server under ITMPDM_* names."""
    if not db_uri:
        print("Database URI is not set; skipping database writeback.")
        return

    for state_name, sql_name in SQL_WRITEBACK_TABLES:
        if state_name in state.tables:
            _ask_db_write(state.get(state_name), sql_name, db_uri)
