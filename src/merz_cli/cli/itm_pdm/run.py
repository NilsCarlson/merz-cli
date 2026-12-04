import argparse
import logging
from datetime import date

import polars as pl
from console_animation import animate

from merz_cli.config import File

from .load import load_sftp_file

logger = logging.getLogger(__name__)

PART_CHOICES = ["full", "sftp-to-db", "exec-sp"]


@animate(
    spinner="⠋⠙⠚⠞⠖⠦⠴⠲⠳⠓",
    interval=0.1,
    start="Loading data from SFTP...",
)
def animate_load_sftp_to_db(
    file: File, dt: date, args: argparse.Namespace
) -> tuple[str, pl.DataFrame]:
    if args.verbose:
        print("Loading from SFTP :::", file.pattern.format(date=dt.strftime("%Y%m%d")))

    file_path, df = load_sftp_file(file, dt, args.ctx.sftp(), args.ctx.config.sftp)

    df = df.with_columns(pl.lit(dt.strftime("%Y%m%d")).alias("DataDate"))
    if len(file.columns) > 0:
        df = df.select(file.columns)
    if len(file.rename_columns) > 0:
        df = df.rename(file.rename_columns)

    if args.verbose:
        print("Writing to DB :::", file.table_name, df.shape)

    df.write_database(
        file.table_name, args.ctx.db_write_uri(), if_table_exists="append"
    )

    return file_path, df


@animate(
    spinner="⠋⠙⠚⠞⠖⠦⠴⠲⠳⠓",
    interval=0.1,
    start="Checking for data in DB...",
)
def check_table_for_date(table_name: str, dt: date, uri: str) -> bool:
    if "ukg" in table_name.lower():
        return True
    df = pl.read_database_uri(
        f"SELECT TOP 1 * FROM {table_name} WHERE DataDate = {dt.strftime('%Y%m%d')}",
        uri,
    )
    return df.height > 0


@animate(
    spinner="⠋⠙⠚⠞⠖⠦⠴⠲⠳⠓",
    interval=0.1,
    start="Running payout stored procedure...",
)
def exec_payout_sp(args: argparse.Namespace):
    date_fmt = "%Y%m%d"
    exec_sp_stmt = (
        f"EXEC StatementValidProcess\n"
        f"\t@SalesDataDate = '{args.sales_date.strftime(date_fmt)}',\n"
        f"\t@RosterDataDate = '{args.roster_date.strftime(date_fmt)}',\n"
        f"\t@AdjustmentsDataDate = '{args.adjustments_date.strftime(date_fmt)}',\n"
        f"\t@SalesThrough = '{args.roster_date.strftime(date_fmt)}',\n"
        "\t@UseLive = 0;"
    )

    print(f"\n{exec_sp_stmt}")

    conn = args.ctx.db_conn()
    assert conn is not None, (
        f"Database connection is NULL: `{conn}`, must be valid connection"
    )

    confirm = input("\nConfirm execute stored procedure (y/n): ")
    if confirm.lower() != "y":
        print("\t\n!! Cancelled stored procedure execution\n")
        return 

    cursor = conn.cursor()
    logger.info("Executing stored procedure StatementValidProcess")
    cursor.execute(exec_sp_stmt)

    conn.commit()
    cursor.close()
    logger.info("Stored procedure StatementValidProcess completed")


def run_run(args: argparse.Namespace) -> None:
    if args.part == "full" or args.part == "sftp-to-db":
        for f in args.ctx.config.files:
            data_date = getattr(args, f.data_date_type, None)
            assert data_date is not None, (
                f"NULL DATE: the date for {f.table_name} does not exist"
            )

            date_in_table = check_table_for_date(
                f.table_name, data_date, args.ctx.db_read_uri()
            )
            if not date_in_table:
                logger.info("Loading %s for %s into DB", f.table_name, data_date)
                print("Date not in Table :::", data_date, f.table_name)
                _, df = animate_load_sftp_to_db(f, data_date, args)
                logger.info("Loaded %s (%s rows) for %s", f.table_name, df.height, data_date)
                print("Loaded file to DB :::", data_date, f.table_name, df.shape)
            else:
                logger.info("Skipping %s for %s (already in DB)", f.table_name, data_date)
                print("Date Exists in DB :::", data_date, f.table_name)

    if args.part == "full" or args.part == "exec-sp":
        exec_payout_sp(args)


def build_run_parser(
    subparsers: argparse._SubParsersAction,
) -> argparse.ArgumentParser:
    run_parser = subparsers.add_parser(
        name="run",
        description="Run itm and pdm SQL payout and presidents club calculation pipeline on NTSRV18",
        help="run payout calculations with specified data date(s)",
    )
    run_parser.add_argument(
        "part",
        choices=PART_CHOICES,
        help="Part of the process to run",
    )
    run_parser.add_argument(
        "-s",
        "--sales-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for sales data, iso format YYYY-MM-DD",
    )
    run_parser.add_argument(
        "-r",
        "--roster-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for roster, iso format YYYY-MM-DD",
    )
    run_parser.add_argument(
        "-a",
        "--adjustments-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for sales adjustments data, iso format YYYY-MM-DD",
    )
    run_parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Verbose printing",
    )

    return run_parser
