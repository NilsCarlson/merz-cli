import argparse

from merz_cli.config import CONFIG_FILE_PATH
from merz_cli.context import AppContext

from .capital import build_cap_parser
from .itm_pdm import build_itm_pdm_parser


def run_cli(ctx: AppContext) -> None:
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
        help="Run the program starting with a break point before executing the command",
    )
    parser.set_defaults(ctx=ctx)

    # create subparsers
    subparsers = parser.add_subparsers(dest="sales_force", required=False)

    # add itm-pdm parser
    build_itm_pdm_parser(subparsers)

    # add cap parser
    build_cap_parser(subparsers)

    # if not print help
    args = parser.parse_args()
    if args.debug:
        breakpoint()

    if args.sales_force is not None and hasattr(args, "func"):
        args.func(args)
    else:
        print(f"\nconfig file: {CONFIG_FILE_PATH}\n")
        parser.print_help()
