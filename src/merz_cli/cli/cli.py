import argparse

import pyodbc

from merz_cli.config import CONFIG_FILE_PATH, Config
from merz_cli.sftp import SftpClient

from .capital import build_cap_parser
from .itm_pdm import build_itm_pdm_parser


def run_cli(config: Config, sftp_client: SftpClient, db: dict[str, str | pyodbc.Connection]) -> None:
    parser = argparse.ArgumentParser(
        prog="merz",
        description=(
            "Manage merz data, payouts, and reports. "
            "Each sub command takes -h|--help for help, e.g. `merz itm-pdm --help`"
        ),
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Run the program starting with a break point in the first line of main()",
    )

    # create subparsers
    subparsers = parser.add_subparsers(dest="sales_force", required=False)

    # add itm-pdm parser
    build_itm_pdm_parser(subparsers, config, sftp_client, db)

    # add cap parser
    build_cap_parser(subparsers)

    # if not print help
    args = parser.parse_args()
    if args.sales_force is not None and hasattr(args, "func"):
        args.func(args)
    else:
        print(f"\nconfig file: {CONFIG_FILE_PATH}\n")
        parser.print_help()
