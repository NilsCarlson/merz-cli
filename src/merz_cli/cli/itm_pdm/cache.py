import argparse
from datetime import date, datetime

from console_animation import animate

from merz_cli.cache import CACHE_DIR, get_latest_dates, get_latest_files, update_cache

from .load import load_sftp_date, load_source_data


def update_and_print(dfs, verbose):
    for k, v in dfs.items():
        update_cache(k, v)
        print(k, f"\n{v}" if verbose else v.shape)


@animate(
    spinner="⠋⠙⠚⠞⠖⠦⠴⠲⠳⠓",
    interval=0.1,
    start="Refreshing data from SFTP...",
)
def animate_refresh_sftp(args):
    dfs = load_sftp_date(args.refresh_date, args.sftp_client, args.config)
    update_and_print(dfs, args.verbose)
    return dfs


@animate(
    spinner="⠋⠙⠚⠞⠖⠦⠴⠲⠳⠓",
    interval=0.1,
    start="Refreshing data from DB...",
)
def animate_refresh_source(args):
    dfs = load_source_data(args.config, args.db.get("read_uri"))
    update_and_print(dfs, args.verbose)
    return dfs


def run_cache(args: argparse.Namespace) -> None:
    if args.refresh_date:
        animate_refresh_sftp(args)

    if args.refresh_defined:
        animate_refresh_source(args)

    defined_latest, sftp_latest = get_latest_dates()

    print(f"Defined last refreshed: {defined_latest.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Most recent SFTP files: {sftp_latest.strftime('%Y-%m-%d')}")

    if args.verbose:
        for t, f in get_latest_files():
            stat = f.stat()
            print_str = (
                f"{t:10}"
                f" {f.stem:50}"
                f" {datetime.fromtimestamp(stat.st_mtime).strftime('%Y-%m-%d %H:%M:%S')}"
                f" {stat.st_size}"
            )
            print("defined", print_str)

    if args.path:
        print()
        print(f"Cache Directory: {CACHE_DIR}")


def build_cache_parser(
    subparsers: argparse.ArgumentParser,
) -> argparse.ArgumentParser:
    cache_parser = subparsers.add_parser(
        name="cache",
        usage="itm-pdm cache [OPTION]",
        description="Manage local data cache",
        help="list, view, refresh cached sftp data locally",
    )
    cache_parser.add_argument(
        "-r",
        "--refresh",
        type=lambda x: date.strptime(x, "%Y-%m-%d") if x else x,
        help="Refresh data for DATE in cache, YYYY-MM-DD, not specified does not refresh",
        dest="refresh_date",
    )
    cache_parser.add_argument(
        "-d",
        "--refresh-defined",
        action="store_true",
        help="Refresh defined source data like payout curve, loas, target payout, rd multiplier, goals, etc",
    )
    cache_parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Show table previews",
    )
    cache_parser.add_argument(
        "--path",
        action="store_true",
        help="Show path to cache directory",
    )
    cache_parser.add_argument(
        "--quiet",
        action="store_true",
        help="Do Not list the cache",
    )

    return cache_parser
