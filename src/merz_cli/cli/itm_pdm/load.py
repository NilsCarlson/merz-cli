import os
from datetime import date

import polars as pl

from merz_cli.config import Config, File, SftpConfig
from merz_cli.sftp import SftpClient


def load_sftp_file(
    config_file: File, dt: date, client: SftpClient, sftp_config: SftpConfig
) -> tuple[str, pl.DataFrame]:
    file_ext = sftp_config.file_ext(dt) if "ukg" not in config_file.name else ".csv"
    file_name = config_file.pattern.format(date=dt.strftime("%Y%m%d")) + file_ext
    file_path = os.path.join(sftp_config.base_path, file_name)

    df = client.download_file_as_dataframe(
        remote_path=file_path,
        encoding=sftp_config.csv_encoding,
        truncate_ragged_lines=sftp_config.truncate_ragged_lines,
        infer_schema_length=sftp_config.infer_schema_length,
    ).with_columns(
        pl.lit(dt).alias("DataDate")
    )
    return (file_path, df)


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

        dfs[file_path.split("/")[-1]] = df

    return dfs


def load_source_data(config: Config, uri: str) -> dict[str, pl.DataFrame]:
    dfs = {}
    for source in config.source_data:
        df = pl.read_database_uri(f"SELECT * FROM {source.table_name}", uri)
        dfs[source.table_name] = df

    return dfs
