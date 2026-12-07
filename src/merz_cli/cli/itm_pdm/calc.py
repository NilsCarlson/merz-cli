import argparse
import logging
from datetime import date

from console_animation import animate

from merz_cli.cache import cache_file_path, update_cache
from merz_cli.engine.itm_pdm import db_add_sources, get_db
from merz_cli.engine.itm_pdm.pipeline import execute_pipeline
from merz_cli.engine.itm_pdm.reconcile import (
    print_reconciliation_report,
    reconcile_against_sql,
)

from .load import load_sftp_file, load_source_table
from .save_results import (
    save_to_database,
    save_to_duckdb,
    save_to_excel,
    save_to_parquet,
)

logger = logging.getLogger(__name__)


def build_sources(args: argparse.Namespace) -> dict:
    db_tables = {}
    cache_dir = args.ctx.config.paths.cache_dir

    # add SFTP files to sources
    for f in args.ctx.config.files:
        data_date = getattr(args, f.data_date_type, None)
        assert data_date is not None, (
            f"NULL DATE: the date for {f.table_name} does not exist"
        )

        fname = f.pattern.format(date=data_date.strftime("%Y%m%d"))
        db_tables[f.table_name] = cache_file_path(fname, cache_dir=cache_dir)

    # add defined data sources to sources
    for source in args.ctx.config.source_data:
        fp = cache_file_path(source.table_name, cache_dir=cache_dir)
        db_tables[source.table_name] = fp

    return db_tables


@animate(
    spinner="⠋⠙⠚⠞⠖⠦⠴⠲⠳⠓",
    interval=0.1,
    start="Ensuring cache...",
)
def ensure_cache_sources(sources: dict, args: argparse.Namespace) -> None:
    cache_dir = args.ctx.config.paths.cache_dir

    # fetch files that dont exist in cache and cache them
    for f in args.ctx.config.files:
        fp = sources[f.table_name]
        if fp.exists():
            continue

        logger.info("Caching missing SFTP file %s", fp.stem)
        print(f"\n\tFile not cached ::: {fp.stem} ::: Caching...")
        data_date = date.strptime(fp.stem.split("_")[-1], "%Y%m%d")
        fn, df = load_sftp_file(f, data_date, args.ctx.sftp(), args.ctx.config.sftp)

        if len(f.columns) > 0:
            df = df.select(f.columns)
        if len(f.rename_columns) > 0:
            df = df.rename(f.rename_columns)

        update_cache(fn, df, cache_dir=cache_dir)
        print(f"\tCached file ::: {fp.stem}")

    # fetch source tables that dont exist in cache and cache them
    for s in args.ctx.config.source_data:
        fp = sources[s.table_name]
        if fp.exists():
            continue

        logger.info("Caching missing source table %s", s.table_name)
        print(f"\n\tSource table not cached ::: {s.table_name} ::: Caching...")
        df = load_source_table(s.table_name, args.ctx.db_read_uri(), query=s.query)
        update_cache(s.table_name, df, cache_dir=cache_dir)
        print(f"\tCached source table ::: {s.table_name}")


def run_calc(args: argparse.Namespace) -> None:
    # build table names and paths to files in cache
    db_source_tables = build_sources(args)

    # make sure tables exist locally
    ensure_cache_sources(db_source_tables, args)

    # load cached files to db
    db = db_add_sources(get_db(), db_source_tables)

    # execute the IC calculation pipeline
    state = execute_pipeline(db, args)

    if args.show_results:
        payout_key = (
            "ValidSemesterPayoutFormat"
            if state.is_semester_end
            else "ValidIntervalPayoutFormat"
        )
        print(f"\n=== {payout_key} ===")
        print(state.get(payout_key))
        print("\n=== ValidPresidentsClubFormat ===")
        print(state.get("ValidPresidentsClubFormat"))

    if args.reconcile:
        recs = reconcile_against_sql(state, args.ctx.db_read_uri())
        print_reconciliation_report(recs)

    if args.write_excel or args.write_excel_local:
        save_to_excel(state, write_local=args.write_excel_local)

    if args.save_duckdb:
        save_to_duckdb(state, write_local=args.write_excel_local)

    if args.save_parquet:
        save_to_parquet(state, write_local=args.write_excel_local)

    if args.write_db:
        save_to_database(state, args.ctx.db_uri())


def build_calc_parser(
    subparsers: argparse._SubParsersAction,
) -> argparse.ArgumentParser:
    calc_parser = subparsers.add_parser(
        name="calc",
        description="Run ITM/PDM calculation pipeline locally",
        help="run ITM/PDM calculations locally",
    )
    calc_parser.add_argument(
        "-s",
        "--sales-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for sales data, iso format YYYY-MM-DD",
    )
    calc_parser.add_argument(
        "-r",
        "--roster-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for roster, iso format YYYY-MM-DD",
    )
    calc_parser.add_argument(
        "-a",
        "--adjustments-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for sales adjustments data, iso format YYYY-MM-DD",
    )
    calc_parser.add_argument(
        "--sales-through",
        required=False,
        default=None,
        type=lambda x: date.fromisoformat(x),
        help="Optional sales cutoff date (YYYY-MM-DD); defaults to --roster-date",
    )
    calc_parser.add_argument(
        "--show-results",
        action="store_true",
        help="Print formatted Payout and PCLUB tables",
    )
    calc_parser.add_argument(
        "--write-excel",
        action="store_true",
        help="Write formatted Payout and PCLUB Excel workbooks to output dir",
    )
    calc_parser.add_argument(
        "--write-excel-local",
        action="store_true",
        help="Write formatted Excel (and DuckDB/Parquet) outputs to current directory",
    )
    calc_parser.add_argument(
        "--save-duckdb",
        action="store_true",
        help="Export all pipeline tables to a local DuckDB file",
    )
    calc_parser.add_argument(
        "--save-parquet",
        action="store_true",
        help="Export all pipeline tables as local Parquet files",
    )
    calc_parser.add_argument(
        "--write-db",
        action="store_true",
        help="Write core and formatted ITMPDM_* tables to SQL Server",
    )
    calc_parser.add_argument(
        "--reconcile",
        action="store_true",
        help="Diff local engine tables against SQL Server Valid* tables",
    )

    return calc_parser
