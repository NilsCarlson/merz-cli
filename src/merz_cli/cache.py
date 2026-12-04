from collections.abc import Generator
from datetime import date
from pathlib import Path

import polars as pl

CACHE_DIR = Path("~/merz/db/cache").expanduser()


def list_cache(cache_dir: Path = CACHE_DIR) -> Generator[Path]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    return cache_dir.iterdir()


def cache_file_path(filename, cache_dir: Path = CACHE_DIR) -> Path:
    return cache_dir.joinpath(filename).with_suffix(".parquet")


def check_cache(filename, cache_dir: Path = CACHE_DIR) -> pl.DataFrame | None:
    fp = cache_file_path(filename, cache_dir=cache_dir)
    if fp.exists():
        return pl.read_parquet(fp)
    return None


def update_cache(filename: str, df: pl.DataFrame, cache_dir: Path = CACHE_DIR) -> None:
    cache_dir.mkdir(parents=True, exist_ok=True)
    df.write_parquet(cache_file_path(filename, cache_dir=cache_dir))


def get_latest_dates(cache_dir: Path = CACHE_DIR) -> tuple[date, date]:
    sftp_latest = date(1900, 1, 1)
    defined_latest = date(1900, 1, 1)
    for f in list_cache(cache_dir=cache_dir):
        if not f.stem[-8:].isnumeric():
            mtime = date.fromtimestamp(f.stat().st_mtime)
            defined_latest = max(mtime, defined_latest)
            continue
        f_dt = date.strptime(f.stem[-8:], "%Y%m%d")
        sftp_latest = max(f_dt, sftp_latest)

    return defined_latest, sftp_latest


def get_latest_files(cache_dir: Path = CACHE_DIR) -> list[tuple[str, Path]]:
    l_files = []

    _, sftp_latest = get_latest_dates(cache_dir=cache_dir)
    for f in list_cache(cache_dir=cache_dir):
        if not f.stem[-8:].isnumeric():
            l_files.append(("defined", f))
            continue

        f_dt = date.strptime(f.stem[-8:], "%Y%m%d")
        if f_dt == sftp_latest:
            l_files.append(("sftp", f))

    return l_files
