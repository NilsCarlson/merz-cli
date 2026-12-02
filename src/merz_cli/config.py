import tomllib
from datetime import date
from pathlib import Path
from pprint import pprint

from pydantic import BaseModel, Field

CONFIG_FILE_PATH = Path("~/.config/itm-pdm-pay/config.toml").expanduser()
CONFIG_FILE_PATH.parent.mkdir(parents=True, exist_ok=True)


class SalesForce(BaseModel):
    name: str
    official_name: str
    value: str


class Hierarchy(BaseModel):
    territory: int
    region: int
    area: int
    nation: int


class SourceTable(BaseModel):
    table_name: str


class File(BaseModel):
    name: str
    columns: list[str] = Field(default_factory=list)
    pattern: str
    rename_columns: dict[str, str] = Field(default_factory=dict)
    table_name: str
    data_date_type: str


class SftpConfig(BaseModel):
    host: str
    port: int
    base_path: str
    csv_encoding: str
    csv_or_excel_cutoff: date
    infer_schema_length: int
    truncate_ragged_lines: bool

    def file_ext(self, dt: date) -> str:
        return ".xlsx" if dt >= self.csv_or_excel_cutoff else ".csv"


class Config(BaseModel):
    files: list[File]
    sftp: SftpConfig
    source_data: list[SourceTable]
    hierarchy: Hierarchy
    sales_forces: list[SalesForce]


def load_config():
    with CONFIG_FILE_PATH.open("rb") as f:
        raw_cfg = tomllib.load(f)
    return Config.model_validate(raw_cfg)


if __name__ == "__main__":
    cfg = load_config()
    pprint(cfg)
