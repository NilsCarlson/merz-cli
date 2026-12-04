import os
from pathlib import Path

import pyodbc

from merz_cli.config import Config, load_config, resolve_config_path
from merz_cli.sftp import SftpClient


class AppContext:
    def __init__(self, config_path: Path | None = None) -> None:
        self._config_path: Path | None = config_path
        # initialize these as None, lazy initalization happens when called
        self._config: Config | None = None
        self._sftp: SftpClient | None = None
        self._db_conn: pyodbc.Connection | None = None

    @property
    def config_path(self) -> Path:
        return resolve_config_path(self._config_path)

    @config_path.setter
    def config_path(self, path: Path | None) -> None:
        self._config_path = path
        self._config = None

    # access config as a property without ()
    @property
    def config(self) -> Config:
        if self._config is None:
            self._config = load_config(self._config_path)
        return self._config

    def sftp(self) -> SftpClient:
        # initialize and connect the sftp client
        if self._sftp is None:
            client = SftpClient(
                host=self.config.sftp.host,
                port=self.config.sftp.port,
                username=os.getenv("MERZ_SFTP_USER", ""),
                password=os.getenv("MERZ_SFTP_PASSWORD", ""),
            )
            client.connect()
            self._sftp = client
        return self._sftp

    def db_conn(self) -> pyodbc.Connection:
        # get database connection
        if self._db_conn is None:
            self._db_conn = pyodbc.connect(os.getenv("MERZ18_CONNSTR", ""))
        return self._db_conn

    def db_read_uri(self) -> str:
        return os.getenv("MERZ18_READ_URI", "")

    def db_write_uri(self) -> str:
        return os.getenv("MERZ18_URI", "")

    def close(self) -> None:
        # make sure all connections close
        sftp = self._sftp
        db_conn = self._db_conn
        self._sftp = None
        self._db_conn = None

        try:
            if sftp is not None:
                sftp.close()
        finally:
            if db_conn is not None:
                db_conn.close()

    # with context 
    def __enter__(self) -> "AppContext":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
