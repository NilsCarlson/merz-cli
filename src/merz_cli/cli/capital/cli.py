import argparse

from .blob import build_blobs_parser, run_blobs
from .run import build_run_parser, run_run


def build_cap_parser(parser: argparse._SubParsersAction):
    capital_parser = parser.add_parser(
        name="cap",
        description="Manage capital data, payouts and reports",
        help="Manage capital data, payouts and reports",
    )

    subparsers = capital_parser.add_subparsers(dest="command", required=False)

    # list available blobs
    blobs_parser = build_blobs_parser(subparsers)
    blobs_parser.set_defaults(func=run_blobs)

    # run the calculation pipeline
    # specify a payout month and blob file
    # ask the user for which blob file to use
    run_parser = build_run_parser(subparsers)
    run_parser.set_defaults(func=run_run)

    return capital_parser
