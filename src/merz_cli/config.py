import os
import tomllib
from datetime import date
from pathlib import Path
from pprint import pprint

from pydantic import BaseModel, Field, field_validator

CONFIG_FILE_PATH = Path("~/.config/merz/config.toml").expanduser()


def resolve_config_path(config_path: Path | None = None) -> Path:
    if config_path is not None:
        return Path(config_path).expanduser()
    env_path = os.getenv("MERZ_CONFIG")
    if env_path:
        return Path(env_path).expanduser()
    return CONFIG_FILE_PATH


class PathsConfig(BaseModel):
    cache_dir: Path = Field(default_factory=lambda: Path("~/merz/db/cache").expanduser())
    capital_output_dir: Path = Field(
        default_factory=lambda: Path("~/merz/db/capital").expanduser()
    )

    @field_validator("cache_dir", "capital_output_dir", mode="after")
    @classmethod
    def _expand_path(cls, v: Path) -> Path:
        return v.expanduser()


class CapitalConfig(BaseModel):
    blob_container: str = "tma-merz-container"
    blob_file_pattern: str = "Device Incentive Compensation IN PROCESS"
    rd_multiplier: float = 0.0
    css_multiplier: float = 0.0
    css_quarter_achievement_payout: float = 0.0


class LoggingConfig(BaseModel):
    log_file: Path | None = None
    log_level: str = "INFO"

    @field_validator("log_file", mode="after")
    @classmethod
    def _expand_log_file(cls, v: Path | None) -> Path | None:
        return v.expanduser() if v is not None else None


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
    paths: PathsConfig = Field(default_factory=PathsConfig)
    capital: CapitalConfig = Field(default_factory=CapitalConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)


def load_config(config_path: Path | None = None) -> Config:
    resolved_path = resolve_config_path(config_path)
    if not resolved_path.exists():
        raise FileNotFoundError(
            f"Config file not found at '{resolved_path}'. "
            "Pass --config PATH or set MERZ_CONFIG to specify an alternate config file."
        )
    with resolved_path.open("rb") as f:
        raw_cfg = tomllib.load(f)
    return Config.model_validate(raw_cfg)


if __name__ == "__main__":
    cfg = load_config()
    pprint(cfg)
