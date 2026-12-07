# merz-cli

CLI and local incentive compensation (IC) calculation engine for Merz North America business units:

- **ITM / PDM** (`merz itm-pdm`): Injectables Territory Managers & Portfolio Development Managers
- **Capital** (`merz cap`): Capital Territory Managers (CTM), Regional Directors (RD), and Clinical Sales Specialists (CSS)

## Requirements

- Python `>=3.14`
- [`uv`](https://docs.astral.sh/uv/)

## Setup

1. Install dependencies:
   ```bash
   uv sync
   ```
2. Configure environment variables (copy `.env.example` or export them in your shell):
   - `MERZ_SFTP_USER`, `MERZ_SFTP_PASSWORD` — SFTP feed credentials
   - `MERZ18_URI` — SQLAlchemy / Polars write URI
   - `MERZ18_READ_URI` — ConnectorX read URI
   - `MERZ18_CONNSTR` — `pyodbc` connection string (stored procedures)
   - `MERZ_BLOB_SHARED_CONTAINER_CONNSTR` — Azure Blob connection string (Capital)
   - `CAPITAL_EXCEL_FILE_PASSWORD` — Password for Capital Excel workbooks
3. Config file:
   - Loaded from `~/.config/merz/config.toml` by default (override via `--config PATH` or `MERZ_CONFIG`).
   - Keep `./config.toml` in sync with `~/.config/merz/config.toml` when changing schema or defaults.

## Usage

Run via `uv run`:

```bash
uv run merz --help
# or with a .env file:
uv run --env-file .env merz --help
```

### ITM / PDM (`merz itm-pdm`)

- **`merz itm-pdm run`**: Load SFTP files into SQL Server and/or execute `StatementValidProcess`.
- **`merz itm-pdm cache`**: Download SFTP files and SQL Server `source_data` tables into local Parquet cache (`~/merz/db/cache/`).
- **`merz itm-pdm calc`**: Run the local Polars + DuckDB IC calculation engine (active `2026S2+` plan rules).

Example:
```bash
uv run merz itm-pdm calc \
  -s 2026-12-04 \
  -a 2026-12-04 \
  -r 2026-11-30 \
  --write-excel \
  --reconcile
```

#### `merz itm-pdm calc` Options
- `-s, --sales-date YYYY-MM-DD` — Sales file date (`HistoricalProductSales`)
- `-r, --roster-date YYYY-MM-DD` — Roster file date (`SalesRoster`)
- `-a, --adjustments-date YYYY-MM-DD` — Sales adjustments file date (`IC_SalesAdjustments`)
- `--sales-through YYYY-MM-DD` — Optional sales cutoff date (defaults to `--roster-date`)
- `--show-results` — Print formatted Payout and President's Club tables
- `--write-excel` — Write formatted `Payout` and `PCLUB` `.xlsx` workbooks to `~/merz/db/itm-pdm/<YYYY-MM>/results/`
- `--write-excel-local` — Write Excel (and DuckDB/Parquet) outputs to the current working directory
- `--save-duckdb` — Export all pipeline tables to `itm_pdm_<YYYYMM>.duckdb`
- `--save-parquet` — Export all pipeline tables to `parquet/*.parquet`
- `--write-db` — Write core and formatted tables to SQL Server under `ITMPDM_*` table names (with overwrite confirmation)
- `--reconcile` — Diff local engine outputs against SQL Server `Valid*` tables and print a reconciliation report

### Capital (`merz cap`)

- **`merz cap blobs`**: List available Capital workbooks in Azure Blob Storage (`tma-merz-container`).
- **`merz cap run`**: Decrypt workbook, run CTM / RD / CSS calculations, and optionally export to Excel (`~/merz/db/capital/<YYYY-MM>/results/`) or SQL Server.

## ITM / PDM Engine Architecture

Located in `src/merz_cli/engine/itm_pdm/`:

- `state.py` / `db.py` — `PipelineState` passes Polars DataFrames between stages while registering each table in DuckDB (`:memory:itmpdm`) with optional file export.
- `overrides.py` — Isolated `2026S2+` territory, employee, and period-specific overrides (roster mirroring, Laguna Beach collapse, LOA/transfer overrides, first-workday hire credit, late-termination rules, and October sales adjustment cutoff).
- `rollup.py` — Shared Territory → Region (per-territory `max` on Sales/Goal for shared territories + `region_pay_multiplier` on averaged payouts) → Area (`RDtoAD` mapping + fixed area divisors) rollup helpers.
- `goals.py`, `sales.py`, `roster.py` — Preprocessing for adjusted goals, adjusted sales, and hierarchical report roster.
- `eligibility.py` — New Hire, LOA (`MoreThan30`, `FYLOADays`, `Stipend`), Transfer (with LOA overlap subtraction), and Combined Eligibility (`TransfersSeparate` and employee-level).
- `draw_payout.py`, `curve_payout.py` — Land monthly draw/bonus payouts and semester curve payouts (multiplier denominator, `PayCurve` linear interpolation, `PayMulti`, `TargetPay`, Nation rollup).
- `eligibility_payout.py`, `catchup.py` — Eligibility-adjusted draw/curve payouts (monthly LOA/hire/transfer/termination rules, Region LOA `+$3,750` max rule, M3–M4 new-hire 80% floor) and cumulative draw catch-up clause.
- `consistency.py`, `presidents_club.py`, `inline_promotion.py` — Consistency medals/multipliers/bonuses, YTD President's Club rankings, and Inline Promotion points/levels (with cached `Historical*` snapshot lookups).
- `payout_format.py` — Formatted outputs matching the target `Payout` (Interval and Semester-End base + M6 TODOs) and `PCLUB` Excel schemas.
- `reconcile.py` — Table-level reconciliation harness comparing local outputs against SQL Server `Valid*` tables or reference Excel workbooks.
