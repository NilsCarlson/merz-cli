# AGENTS.md

## Environment & Commands

- **Toolchain**: Python `>=3.14` managed with `uv` (`uv_build` backend).
- **Run CLI**: `uv run --env-file .env merz <subcommand>` (entry point: `merz_cli:main`).
  - Env vars are read via `os.getenv` only—`.env` is not auto-loaded by Python code. See `.env.example` for required variables.
- **No test/lint suite configured**: `pyproject.toml` has no test, lint, format, or typecheck tools configured yet. Verify changes by importing modules or running targeted `uv run python -c ...` checks.

## Critical Runtime Gotchas

- **Config file location**: `src/merz_cli/config.py` reads `~/.config/itm-pdm-pay/config.toml`, **not** the repo's `./config.toml`. Keep them in sync when changing config schema or defaults.
- **Eager startup connections**: `src/merz_cli/main.py` connects to SFTP (`MERZ_SFTP_USER`, `MERZ_SFTP_PASSWORD`) and SQL Server (`MERZ18_CONNSTR` via `pyodbc`) *before* `argparse` runs. Even `merz --help` or `merz cap ...` will fail without valid SFTP/DB credentials and connectivity.
- **Interactive prompts**: `cap run` (without `--use-latest-blob`, or when overwriting DB tables/Excel files) and `itm-pdm run exec-sp` prompt on `stdin`.
- **Hardcoded local paths**:
  - ITM/PDM parquet cache: `~/merz/db/cache/` (`src/merz_cli/cache.py`).
  - Capital Excel output: `~/merz/db/capital/<YYYY-MM>/results/Capital_Payout_<YYYYMM>.xlsx` unless `--write-excel-local` is passed (`src/merz_cli/cli/capital/save_results.py`).

## Architecture

- `src/merz_cli/cli/`: `argparse` subcommands split into two business units:
  - `merz itm-pdm {run,cache,calc}`:
    - `run`: Loads SFTP files into SQL Server (`MERZ18_URI`) if `DataDate` is absent and/or executes `EXEC StatementValidProcess` via `pyodbc`.
    - `cache`: Downloads SFTP files and SQL Server `source_data` tables into local `.parquet` files.
    - `calc`: Runs the in-progress local DuckDB (`:memory:itmpdm`) pipeline in `src/merz_cli/engine/itm_pdm/pipeline.py` against cached parquet files.
  - `merz cap {blobs,run}`:
    - Pulls password-protected Excel workbooks (`Device Incentive Compensation IN PROCESS*`) from Azure Blob container `tma-merz-container`, decrypts with `msoffcrypto`, loads `DataFY{cy}`, `DataFY{cy-1}`, and `Sales Roster` plus SQL Server lookup tables (`CAPITAL_CSS_to_CTM`, `CAPITAL_CTM_Quarter_Achievement_Goal`, `CAPITAL_RD_Quarter_Achievement_Goal`), and runs `src/merz_cli/engine/capital/calc.py` (`ctm.py`, `rd.py`, `css.py`).
- `src/merz_cli/engine/capital/pipeline_code*.py`: Unused Flowfile-generated reference scripts; not imported by the CLI.

## Domain & Data Quirks

- **Fiscal calendar** (`src/merz_cli/utils.py`): Fiscal year/quarter/semester is shifted +6 months from calendar date (FY starts July 1).
- **SFTP file formats**: `sftp.csv_or_excel_cutoff` in `config.toml` switches SFTP files between `.csv` (`MacRoman` encoding) and `.xlsx` by date, except `ukg_roster` which is always `.csv` (and skipped by `check_table_for_date`).
- **Database drivers**:
  - `MERZ18_CONNSTR`: `pyodbc` (stored procedures).
  - `MERZ18_URI`: SQLAlchemy/Polars `write_database` (Capital also rewrites this to `<base>?encrypt=true` for `pl.read_database_uri`).
  - `MERZ18_READ_URI`: `connectorx` via `pl.read_database_uri` (ITM/PDM reads).
- **Hardcoded Capital multipliers**: `rd_multiplier=1.25`, `css_multiplier=0.57` (`src/merz_cli/cli/capital/run.py`), and `css_quarter_achievement_payout=4000.0` (`src/merz_cli/engine/capital/calc.py`).
