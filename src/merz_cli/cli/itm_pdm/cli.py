import argparse

import pyodbc

from merz_cli.config import Config
from merz_cli.sftp import SftpClient

from .cache import build_cache_parser, run_cache
from .calc import build_calc_parser, run_calc
from .run import build_run_parser, run_run


def build_itm_pdm_parser(
    parser: argparse.ArgumentParser,
    config: Config,
    sftp_client: SftpClient,
    db: dict[str, str | pyodbc.Connection],
) -> None:
    itm_pdm_parser = parser.add_parser(
        name="itm-pdm",
        usage="merz itm-pdm",
        description="Manage itm and pdm data, payouts and reports",
        help="Manage itm and pdm data, payouts and reports",
    )

    subparsers = itm_pdm_parser.add_subparsers(dest="command", required=False)

    # run command
    # runs payout process for specified dates
    # 1 date, all same date; 3 dates, all different
    run_parser = build_run_parser(subparsers)
    run_parser.set_defaults(
        func=run_run, sftp_client=sftp_client, config=config, db=db
    )

    cache_parser = build_cache_parser(subparsers)
    cache_parser.set_defaults(
        func=run_cache, sftp_client=sftp_client, config=config, db=db
    )

    calc_parser = build_calc_parser(subparsers)
    calc_parser.set_defaults(func=run_calc, config=config)

    return itm_pdm_parser
