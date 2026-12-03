import os

import pyodbc

from merz_cli.config import Config, load_config
from merz_cli.sftp import SftpClient


class AppContext:
    def __init__(self) -> None:
        # initialize all as None loaded when called
        self._config: Config | None = None
        self._sftp: SftpClient | None = None
        self._db_conn: pyodbc.Connection | None = None

    # access config as a property without ()
    @property
    def config(self) -> Config:
        if self._config is None:
            self._config = load_config()
        return self._config

    def sftp(self) -> SftpClient:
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

    def __enter__(self) -> "AppContext":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
