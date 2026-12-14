import argparse
import logging
import os
import sys
from datetime import date
from pathlib import Path

import polars as pl

from merz_cli.blob import get_capital_blobs, get_container, get_latest_capital_blob
from merz_cli.engine.capital import calculate_payouts
from merz_cli.excel import decrypt_excel_bytes
from merz_cli.utils import parse_fiscal_year

from .save_results import save_to_database, save_to_excel

logger = logging.getLogger(__name__)


def user_select_blob(blobs: list) -> dict:
    # check if blobs are empty or None
    if not blobs:
        print("\n\tNo matching Capital blobs found in container.\n\tQuitting.")
        sys.exit(1)

    # sort by modified time, ascending order
    blobs.sort(key=lambda b: b.last_modified)

    # get defulat blob id
    default_blob_id = len(blobs) - 1
    # create a list of valid blob ids
    valid_blob_ids = list(range(len(blobs)))

    # print blobs titles and info
    print()
    print(f"Select a blob by id below (valid blob ids:{valid_blob_ids}, default: {default_blob_id})\n")
    print(f"\t{"ID":<3} {"DATE ↓":18} {"FILE"}")

    # print each blob, id, and date
    for i, b in enumerate(blobs):
        print(f"\t{i}   {b.last_modified.strftime("%Y-%m-%d %H:%M")}   \"{b.name}\"")

    # ask user to select blob id
    blob_id = input(f"\n\tBlob id ('d' for default id={default_blob_id}, non number to cancel 'n'): ")

    # decide action from user input
    blob = None
    if blob_id == "d":
        # use default blob if left blank
        blob = blobs[default_blob_id]
        print(f"\tSelected blob (default={default_blob_id}): \"{blob.name}\"")
    elif blob_id is None or not blob_id.isnumeric():
        # quit the program if no blob is selected
        print("\n\tInvalid blob id selected\n\tQuitting, select valid blob to run")
        sys.exit()
    elif int(blob_id) >= len(blobs):
        # quit the program if selected blob is out of the list
        print(f"\n\tSelected blob '{blob_id}', must be in range 0-{len(blobs) - 1}\n\tQuitting, select valid blob to run")
        sys.exit()
    else:
        # use input blob id
        blob_id = int(blob_id)
        blob = blobs[blob_id]
        print(f"\tSelected blob: \"{blob.name}\"")

    return blob


def run_run(args: argparse.Namespace):
    cap_cfg = args.ctx.config.capital

    # build sheet names for current year sales, previous year sales, and roster
    cy = parse_fiscal_year(args.payout_month)
    cy_sheet = f"DataFY{cy}"
    py_sheet = f"DataFY{int(cy) - 1}"
    roster_sheet = "Sales Roster"

    if args.local_file:
        local_path = Path(args.local_file).expanduser()
        if not local_path.exists():
            print(f"\n\tLocal file not found: {local_path}\n\tQuitting.")
            sys.exit(1)
        logger.info("Running capital payouts for %s using local file '%s'", args.payout_month, local_path)
        print(f"\nUsing Local File: \"{local_path}\"\n")
        raw_bytes = local_path.read_bytes()
        try:
            file_sheets = pl.read_excel(
                raw_bytes, sheet_name=[cy_sheet, py_sheet, roster_sheet]
            )
        except Exception:
            assert args.file_password is not None, (
                "Local file appears encrypted; a password must be provided via --file-password or CAPITAL_EXCEL_FILE_PASSWORD"
            )
            decrypted_bytes = decrypt_excel_bytes(raw_bytes, args.file_password)
            file_sheets = pl.read_excel(
                decrypted_bytes, sheet_name=[cy_sheet, py_sheet, roster_sheet]
            )
    else:
        # make sure blob connection string exists
        assert args.conn_str is not None, (
            "Azure Blob Storage connection string must be provided"
        )
        blob_container = get_container(args.conn_str, container_name=cap_cfg.blob_container)

        # use the latest blob if arg specified or ask the user to pick a blob
        if args.use_latest_blob:
            blob = get_latest_capital_blob(blob_container, file_pattern=cap_cfg.blob_file_pattern)
            if blob is None:
                print("\n\tNo matching Capital blobs found in container.\n\tQuitting.")
                sys.exit(1)
            print(f"\nUsing Latest BLOB: {blob.last_modified} \"{blob.name}\"\n")
        else:
            blobs = get_capital_blobs(blob_container, file_pattern=cap_cfg.blob_file_pattern)
            blob = user_select_blob(blobs)

        logger.info("Running capital payouts for %s using blob '%s'", args.payout_month, blob.name)

        # download selected blob
        downloaded_blob = blob_container.download_blob(blob)

        # make sure file password exists
        assert args.file_password is not None, "A password for the file must be provided"
        decrypted_bytes = decrypt_excel_bytes(downloaded_blob.readall(), args.file_password)

        # get excel file in to dataframes
        file_sheets = pl.read_excel(
            decrypted_bytes, sheet_name=[cy_sheet, py_sheet, roster_sheet]
        )
    # css to ctm mapping
    css_to_ctm = pl.read_database_uri(
        "SELECT * FROM CAPITAL_CSS_to_CTM;", args.db_uri.split("?")[0] + "?encrypt=true"
    )
    ctm_sales_goal = pl.read_database_uri(
        "SELECT * FROM CAPITAL_CTM_Quarter_Achievement_Goal;", args.db_uri.split("?")[0] + "?encrypt=true"
    )
    rd_sales_goal = pl.read_database_uri(
        "SELECT * FROM CAPITAL_RD_Quarter_Achievement_Goal;", args.db_uri.split("?")[0] + "?encrypt=true"
    )

    # the payout pipeline calculations
    results = calculate_payouts(
        file_sheets[roster_sheet],
        file_sheets[cy_sheet],
        file_sheets[py_sheet],
        css_to_ctm,
        args.payout_month,
        ctm_sales_goal,
        rd_sales_goal,
        rd_multiplier=cap_cfg.rd_multiplier,
        css_multiplier=cap_cfg.css_multiplier,
        css_quarter_achievement_payout=cap_cfg.css_quarter_achievement_payout,
    )

    print()
    # print results if the arg is specified
    if args.show_results:
        for name, df in results.items():
            print(name)
            print(df)
            print()

    # write results to database if arg is specified
    if args.write_db:
        save_to_database(results, args, raw_capital_sales=file_sheets[cy_sheet])
    else:
        print("NOT SAVED TO DATABASE")
        print()

    # write to excel file if an arg is specified
    # wrtie excel to file system db or current directory
    if args.write_excel or args.write_excel_local or args.write_only_payout_month:
        save_to_excel(results, args)
    else:
        print("NOT SAVED TO EXCEL FILE")

    print()


def build_run_parser(subparsers: argparse._SubParsersAction):
    CONNSTR = os.getenv("MERZ_BLOB_SHARED_CONTAINER_CONNSTR")
    FILE_PASSWORD = os.getenv("CAPITAL_EXCEL_FILE_PASSWORD")
    DB_URI = os.getenv("MERZ18_URI")

    run_parser = subparsers.add_parser(
        name="run",
        help="Run the capital payout process with a blob file and payout month",
        description="Run the capital payout process with a blob file and payout month",
    )
    run_parser.add_argument(
        "-m",
        "--payout-month",
        required=True,
        type=lambda m: date.strptime(f"{m}-01", "%Y-%m-%d"),
        help="Month to calculate payouts for, format: YYYY-MM",
        dest="payout_month",
    )
    run_parser.add_argument(
        "--show-results",
        action="store_true",
        help="Print the resulting tables",
        dest="show_results",
    )
    run_parser.add_argument(
        "--use-latest-blob",
        action="store_true",
        required=False,
        help="Use the most recently uploaded capital file in blob storage",
        dest="use_latest_blob",
    )
    run_parser.add_argument(
        "--local-file",
        default=None,
        required=False,
        type=str,
        help="Path to a local Capital Excel workbook (bypasses Azure Blob Storage)",
        dest="local_file",
    )
    run_parser.add_argument(
        "--write-db",
        action="store_true",
        required=False,
        help="Write results to database",
        dest="write_db",
    )
    run_parser.add_argument(
        "--write-excel",
        action="store_true",
        required=False,
        help="Write results to excel file",
        dest="write_excel",
    )
    run_parser.add_argument(
        "--write-only-payout-month",
        action="store_true",
        required=False,
        help="Write only the payout month results to excel file",
        dest="write_only_payout_month",
    )
    run_parser.add_argument(
        "--write-excel-local",
        action="store_true",
        required=False,
        help="Write results to excel file in current directory instead of merz file database",
        dest="write_excel_local",
    )
    run_parser.add_argument(
        "--conn-str",
        default=CONNSTR,
        required=False,
        type=str,
        help="Azure blob container connection string",
        dest="conn_str",
    )
    run_parser.add_argument(
        "--file-password",
        default=FILE_PASSWORD,
        required=False,
        type=str,
        help="Password to unlock excel file",
        dest="file_password",
    )
    run_parser.add_argument(
        "--db-uri",
        default=DB_URI,
        required=False,
        type=str,
        help="URI of database to write results",
        dest="db_uri",
    )

    return run_parser
