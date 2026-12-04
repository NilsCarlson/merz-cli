import argparse
import os

from merz_cli.blob import get_capital_blobs, get_container


def run_blobs(args: argparse.Namespace):
    assert args.conn_str is not None, "Azure Blob Storage connection string must be provided"

    cap_cfg = args.ctx.config.capital
    # get azure blob container and capital blobs
    container = get_container(args.conn_str, container_name=cap_cfg.blob_container)
    blobs = get_capital_blobs(container, file_pattern=cap_cfg.blob_file_pattern)

    # print the list of available blob files
    msg = "  Capital Excel Files in Azure Blob Storage"
    print(f"\n{msg}\n{"-" * len(msg)}\n")
    print(f"\t{"MODIFIED":25} {"FILE"}")
    for b in blobs:
        print(f"\t{b.last_modified} \"{b.name}\"")
    print()


def build_blobs_parser(subparsers: argparse._SubParsersAction):
    CONNSTR = os.getenv("MERZ_BLOB_SHARED_CONTAINER_CONNSTR")

    blob_parser = subparsers.add_parser(
        name="blobs",
        help="List and see all available blobs to calculate capital payouts with",
        description="List and see all available blobs to calculate capital payouts with",
    )
    blob_parser.add_argument(
        "-c",
        "--conn-str",
        default=CONNSTR,
        required=False,
        type=str,
        help="Azure blob container connection string",
        dest="conn_str",
    )

    return blob_parser
