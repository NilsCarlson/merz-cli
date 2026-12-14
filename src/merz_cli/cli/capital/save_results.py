import argparse
import os
from datetime import date
from pathlib import Path

import polars as pl
from sqlalchemy import create_engine, text
from xlsxwriter import Workbook

from merz_cli.utils import parse_fiscal_quarter

CAPITAL_SALES_FLOAT_COLS = (
    "Rate",
    "UX Revenue",
    "Upgrade Revenue",
    "Merz Revenue",
    "Injectable Revenue",
    "TD Revenue",
    "Neocutis",
    "Device Revenue",
    "UX Initial Revenue",
    "UX Catch-Up Revenue",
    "UPG Revenue",
    "Catch-Up UPG Revenue",
    "Total Revenue",
    "Total Paid",
    "Lead Rep IC Upgrade",
    "Lead Rep IC New UX",
    "Lead Compensation",
    "Initial Revenue for Template",
    "Catch Up Revenue for Template",
)

CAPITAL_SALES_INT_COLS = (
    "Ship To Account",
    "Sales Document",
    "Count",
    "UX Count",
)

CAPITAL_SALES_COLUMNS = (
    "PayoutMonth",
    "Region",
    "Territory",
    "Territory Name",
    "Device TM",
    "Emp ID",
    "FYQTR",
    "Year-Mo",
    "SystemType",
    "Ship To Account",
    "Account Name",
    "Sales Document",
    "Count",
    "Sales Type",
    "UX Count",
    "Rate",
    "Transfer",
    "UX Revenue",
    "Upgrade Revenue",
    "Merz Revenue",
    "Injectable Revenue",
    "TD Revenue",
    "Neocutis",
    "Device Revenue",
    "Payment Status",
    "UX Initial Revenue",
    "UX Catch-Up Revenue",
    "UPG Revenue",
    "Catch-Up UPG Revenue",
    "Total Revenue",
    "Catch-Up Month",
    "Total Paid",
    "Comment",
    "Lead Rep",
    "Lead Rep IC Upgrade",
    "Lead Rep IC New UX",
    "Lead Compensation",
    "Initial Revenue for Template",
    "Catch Up Revenue for Template",
    "Comments",
)


def _clean_float_expr(col_name: str, dtype: pl.DataType) -> pl.Expr:
    """Clean formatted currency strings (e.g. ' $-   ') and cast to Float64."""
    if dtype.is_numeric():
        return pl.col(col_name).cast(pl.Float64, strict=False).alias(col_name)
    cleaned = (
        pl.col(col_name)
        .cast(pl.String)
        .str.strip_chars()
        .str.replace_all(r"[\$,]", "")
        .str.strip_chars()
    )
    return (
        pl.when(cleaned.is_null() | (cleaned == ""))
        .then(pl.lit(None, dtype=pl.Float64))
        .when(cleaned == "-")
        .then(pl.lit(0.0, dtype=pl.Float64))
        .otherwise(cleaned.cast(pl.Float64, strict=False))
        .alias(col_name)
    )


def prepare_capital_sales_for_db(
    raw_df: pl.DataFrame, payout_month: date
) -> pl.DataFrame:
    """Clean raw DataFY{YYYY} Excel rows to match dbo.CAPITAL_Sales (40 columns)."""
    # 1. Trim header whitespace (e.g., 'Upgrade Revenue ' -> 'Upgrade Revenue')
    renamed = raw_df.rename({c: c.strip() for c in raw_df.columns})

    # 2. Drop completely blank trailing Excel rows
    non_empty = renamed.filter(~pl.all_horizontal(pl.all().is_null()))

    # 3. Clean numeric & string columns to match dbo.CAPITAL_Sales schema
    exprs: list[pl.Expr] = [pl.lit(payout_month).cast(pl.Date).alias("PayoutMonth")]
    for col in CAPITAL_SALES_COLUMNS[1:]:
        if col not in non_empty.columns:
            dtype = (
                pl.Float64
                if col in CAPITAL_SALES_FLOAT_COLS
                else (pl.Int64 if col in CAPITAL_SALES_INT_COLS else pl.String)
            )
            exprs.append(pl.lit(None, dtype=dtype).alias(col))
        elif col in CAPITAL_SALES_FLOAT_COLS:
            exprs.append(_clean_float_expr(col, non_empty.schema[col]))
        elif col in CAPITAL_SALES_INT_COLS:
            exprs.append(
                pl.col(col).cast(pl.Float64, strict=False).cast(pl.Int64, strict=False).alias(col)
            )
        else:
            exprs.append(pl.col(col).cast(pl.String).str.strip_chars().alias(col))

    return non_empty.select(exprs)


def upsert_capital_sales(
    raw_df: pl.DataFrame, payout_month: date, db_uri: str
) -> int:
    """Upsert raw DataFY{YYYY} snapshot into dbo.CAPITAL_Sales scoped to PayoutMonth."""
    prepared = prepare_capital_sales_for_db(raw_df, payout_month)
    engine = create_engine(db_uri)
    try:
        with engine.begin() as conn:
            existing = conn.execute(
                text("SELECT COUNT(*) FROM dbo.CAPITAL_Sales WHERE PayoutMonth = :pm"),
                {"pm": payout_month},
            ).scalar()

            if existing and existing > 0:
                overwrite = input(
                    f"\tTable 'dbo.CAPITAL_Sales' already has {existing} rows for PayoutMonth {payout_month}\n"
                    f"\toverwrite this month's snapshot? (y/N): "
                )
                if overwrite.strip().lower() != "y":
                    print(f"\t!! Aborted write of 'dbo.CAPITAL_Sales' for {payout_month}\n")
                    return 0

                conn.execute(
                    text("DELETE FROM dbo.CAPITAL_Sales WHERE PayoutMonth = :pm"),
                    {"pm": payout_month},
                )
    finally:
        engine.dispose()

    print(f"\tAppending {prepared.height} rows to 'dbo.CAPITAL_Sales' for PayoutMonth {payout_month}")
    nr = prepared.write_database(
        table_name="CAPITAL_Sales", connection=db_uri, if_table_exists="append"
    )
    print(f"\tWrote 'dbo.CAPITAL_Sales' ({nr} rows written)\n")
    return nr


def ask_db_write(df: pl.DataFrame, table_name: str, db_uri: str):
    print(f"\tWriting table '{table_name}' to database")
    # try writing to table if it fails with ValueError
    # ask the user to overwrite the existing table
    try:
        nr = df.write_database(
            table_name=table_name, connection=db_uri, if_table_exists="fail"
        )
    except ValueError:
        overwrite = input(f"\tTable '{table_name}' already exists\n\toverwrite it? (y/N): ")

        # skip if user did not confirm overwrite
        if overwrite.strip().lower() != "y":
            print(f"\t!! Aborted write of table '{table_name}'\n")
            return 

        # overwrite table
        nr = df.write_database(
            table_name=table_name, connection=db_uri, if_table_exists="replace"
        )

    print(f"\tWrote '{table_name}' to data base")
    print(f"\t{nr} rows written\n")


def save_to_database(
    results: dict[str, pl.DataFrame],
    args: argparse.Namespace,
    raw_capital_sales: pl.DataFrame | None = None,
) -> None:
    # make sure the db uri exists
    if args.db_uri is None or args.db_uri == "":
        print(f"Database URI is not valid: {args.db_uri}\nNot writing to database")
        return

    payout_month_str = args.payout_month.strftime("%Y%m")

    # write table to database 
    # if the table exists in the database ask the user to overwrite
    for tn, df in results.items():
        # create table name
        table_name = f"CAPITAL_{tn}_{payout_month_str}"
        ask_db_write(df, table_name, args.db_uri)

    # upsert raw DataFY{YYYY} snapshot into dbo.CAPITAL_Sales scoped by PayoutMonth
    if raw_capital_sales is not None:
        upsert_capital_sales(raw_capital_sales, args.payout_month, args.db_uri)

    print()


def get_results_excel_path(
    payout_month: date,
    write_local: bool,
    output_dir: Path | None = None,
) -> str:
    # format payout month to use in file name
    payout_month_str = payout_month.strftime("%Y%m")
    # excel file name
    excel_file_name = f"Capital_Payout_{payout_month_str}.xlsx"

    # set path to file name if write local is true
    if write_local:
        return excel_file_name

    # format payout month to use as payout month directory name
    payout_month_db_dir_name = payout_month.strftime("%Y-%m")
    base_dir = output_dir if output_dir is not None else Path("~/merz/db/capital").expanduser()
    # create excel file path
    excel_file_path = base_dir / payout_month_db_dir_name / "results" / excel_file_name

    return str(excel_file_path)


def filter_only_payout_month(payout_month: date, results: dict[str, pl.DataFrame]) -> dict[str, pl.DataFrame]:
    # filter only current month and quarter payout results
    # get current quarter
    fy_quarter = parse_fiscal_quarter(payout_month)

    # filter quarter acheivement by quarter
    # filter commission by month
    filtered_results = {}
    for sheet, df in results.items():
        if "quarter" in sheet.lower():
            filtered_results[sheet] = df.filter(pl.col("Fiscal Quarter") == fy_quarter)
        else:
            filtered_results[sheet] = df.filter(pl.col("Year-Mo") == payout_month)

    return filtered_results


def save_to_excel(
    results: dict[str, pl.DataFrame], args: argparse.Namespace
) -> None:
    output_dir = (
        args.ctx.config.paths.capital_output_dir
        if hasattr(args, "ctx") and args.ctx is not None
        else None
    )
    # get the excel file path to write the dataframes to as sheets
    excel_file_path = get_results_excel_path(
        args.payout_month, args.write_excel_local, output_dir=output_dir
    )

    # check if the file path exists
    # as the user to overwrite or skip writing to excel
    if os.path.exists(excel_file_path):
        print(f"\n\tFile Path: \"{excel_file_path}\"")
        confirm = input("\tThe file path exist do you want to overwrite? (y/N):")

        if confirm.strip().lower() != "y":
            print("\n\tNot saving to excel.\n")
            return 

    # if set filter only payout month results
    # keeps current quarter achievement results
    if args.write_only_payout_month:
        results = filter_only_payout_month(args.payout_month, results)

    # ensure output directory exists before creating workbook
    Path(excel_file_path).parent.mkdir(parents=True, exist_ok=True)

    # create workbook
    excel_wb = Workbook(excel_file_path)
    print(f"\n\tWRITING EXCEL FILE: \"{excel_wb.filename}\"\n") 

    # Write each df to the excel file as a sheet
    # format revenue and commission columns as dollars
    # format id colomns as general numbers without commas
    for sheet_name, df in results.items():
        revenue_col_formats = {
            c: "$#,##0.00"
            for c in df.columns
            if "revenue" in c.lower()
        }
        commission_col_formats = {
            c: "$#,##0.00"
            for c in df.columns
            if "commission" in c.lower()
        }
        id_col_formats = {
            c: "####"
            for c in df.columns
            if "bmid" in c.lower()
        }

        df.write_excel(
            workbook=excel_wb, 
            worksheet=sheet_name[:30],  # excel only allows sheet names to be 30 chars max
            column_formats={
                **id_col_formats,
                **revenue_col_formats,
                **commission_col_formats,
            }
        )
        print(f"\tWrote sheet: {sheet_name:30} {df.shape}")

    # close and write the excel workbook
    excel_wb.close()
