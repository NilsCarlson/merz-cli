import argparse
import os

from merz_cli.blob import get_capital_blobs, get_container


def run_blobs(args: argparse.Namespace):
    assert args.conn_str is not None, "Azure Blob Storage connection string must be provided"
    container = get_container(args.conn_str)
    blobs = get_capital_blobs(container)

    msg = "  Capital Excel Files in Azure Blob Storage"
    print(f"\n{msg}\n{"-" * len(msg)}\n")
    print(f"\t{"MODIFIED":25} {"FILE"}")
    for b in blobs:
        print(f"\t{b.last_modified} \"{b.name}\"")
    print()


def build_blobs_parser(subparsers: argparse.ArgumentParser):
    CONNSTR = os.getenv("MERZ_BLOB_SHARED_CONTAINER_CONNSTR")

    blob_parser = subparsers.add_parser("blobs")
    blob_parser.add_argument(
        "-d",
        "--use-latest-blob",
        action="store_true",
        required=False,
        help="Use the most recently uploaded capital file in blob storage",
        dest="use_latest_blob",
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
