import argparse

import pyodbc

from merz_cli.config import Config
from merz_cli.sftp import SftpClient

from .cache import build_cache_parser, run_cache
from .calc import build_calc_parser, run_calc
from .run import build_run_parser, run_run


def build_itm_pdm_parser(
    parser: argparse._SubParsersAction,
    config: Config,
    sftp_client: SftpClient,
    db: dict[str, str | pyodbc.Connection],
) -> None:
    # create itm-pdm parser
    itm_pdm_parser = parser.add_parser(
        name="itm-pdm",
        description="Manage itm and pdm data, payouts and reports",
        help="Manage itm and pdm data, payouts and reports",
    )
    # add itm-pdm global defaults
    itm_pdm_parser.set_defaults(sftp_client=sftp_client, config=config, db=db)

    # add subparsers for subcommands
    subparsers = itm_pdm_parser.add_subparsers(dest="command", required=False)

    # run command
    # runs payout process for specified dates
    # 1 date, all same date; 3 dates, all different
    run_parser = build_run_parser(subparsers)
    run_parser.set_defaults(func=run_run)

    # list dates and files in cache
    # add to cache
    cache_parser = build_cache_parser(subparsers)
    cache_parser.set_defaults(func=run_cache)

    # caclulate payouts using local pipeline
    # cache files for dates not already cached
    calc_parser = build_calc_parser(subparsers)
    calc_parser.set_defaults(func=run_calc)

    return itm_pdm_parser
