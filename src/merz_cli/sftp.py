import io

import paramiko
import polars as pl


class SftpClient:
    # client to interact with merz sftp file server
    # itm/pdm sales, sales roster (all teams), itm/pdm sales adjustments
    # UKG roster feed
    def __init__(
        self,
        host: str,
        port: int,
        username: str,
        password: str,
    ):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.ssh: paramiko.SSHClient | None = None
        self.sftp: paramiko.SFTPClient | None = None

    def connect(self) -> None:
        self.ssh = paramiko.SSHClient()
        self.ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        self.ssh.connect(
            self.host,
            port=self.port,
            username=self.username,
            password=self.password,
        )
        self.sftp = self.ssh.open_sftp()

    def download_file_as_dataframe(
        self,
        remote_path: str,
        encoding: str = "MacRoman",
        truncate_ragged_lines: bool = True,
        infer_schema_length: int = 10000,
    ) -> pl.DataFrame:
        if not self.sftp:
            return pl.DataFrame({"Error Message": ["sftp connection does not exist"]})

        file_ext = remote_path.split(".")[-1].lower()

        with self.sftp.open(remote_path) as remote_file:
            file_content = remote_file.read()

        if file_ext == "csv":
            df = pl.read_csv(
                io.BytesIO(file_content),
                encoding=encoding,
                truncate_ragged_lines=truncate_ragged_lines,
                infer_schema_length=infer_schema_length,
            )
        elif file_ext == "xlsx":
            df = pl.read_excel(
                io.BytesIO(file_content),
                infer_schema_length=infer_schema_length,
            )
        else:
            return pl.DataFrame({"Error Message": [f"Unsupported file format: {file_ext}. Only CSV and XLSX supported."]})

        return df

    def close(self) -> None:
        if self.sftp:
            self.sftp.close()
        if self.ssh:
            self.ssh.close()

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
