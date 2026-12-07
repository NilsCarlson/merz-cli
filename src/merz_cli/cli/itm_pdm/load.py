from datetime import date
from pathlib import Path

import polars as pl

from merz_cli.config import Config, File, SftpConfig
from merz_cli.sftp import SftpClient


def load_sftp_filename(
    file_name, client: SftpClient, sftp_config: SftpConfig
) -> tuple[str, pl.DataFrame]:
    file_path = Path(sftp_config.base_path).joinpath(file_name)
    data_date = file_path.stem.split("_")[-1]

    df = client.download_file_as_dataframe(
        remote_path=file_path.as_posix(),
        encoding=sftp_config.csv_encoding,
        truncate_ragged_lines=sftp_config.truncate_ragged_lines,
        infer_schema_length=sftp_config.infer_schema_length,
    ).with_columns(
        pl.lit(data_date).str.to_date("%Y%m%d").alias("DataDate")
    )
    return (file_path.name, df)


def load_sftp_file(
    config_file: File, dt: date, client: SftpClient, sftp_config: SftpConfig
) -> tuple[str, pl.DataFrame]:
    file_ext = sftp_config.file_ext(dt) if "ukg" not in config_file.name else ".csv"
    file_name = config_file.pattern.format(date=dt.strftime("%Y%m%d")) + file_ext
    return load_sftp_filename(file_name, client, sftp_config)


def load_sftp_date(
    dt: date, client: SftpClient, config: Config
) -> dict[str, pl.DataFrame]:
    dfs = {}

    for f in config.files:
        file_path, df = load_sftp_file(f, dt, client, config.sftp)

        if len(f.columns) > 0:
            df = df.select(f.columns)

        if len(f.rename_columns) > 0:
            df = df.rename(f.rename_columns)

        dfs[file_path] = df

    return dfs


def load_source_table(
    table_name: str, uri: str, query: str | None = None
) -> pl.DataFrame:
    stmt = query if query else f"SELECT * FROM {table_name}"
    return pl.read_database_uri(stmt, uri)


def load_source_data(config: Config, uri: str) -> dict[str, pl.DataFrame]:
    dfs = {}
    for source in config.source_data:
        dfs[source.table_name] = load_source_table(
            source.table_name, uri, query=source.query
        )

    return dfs
