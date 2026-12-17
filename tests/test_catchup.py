"""Synthetic edge-case unit tests for `calculate_catchup` (CATCHUP_CALCULATION_SPEC.md)."""

from __future__ import annotations

from datetime import date

import duckdb
import polars as pl

from merz_cli.config import (
    Config,
    Hierarchy,
    ItmPdmConfig,
    SftpConfig,
)
from merz_cli.engine.itm_pdm.catchup import calculate_catchup
from merz_cli.engine.itm_pdm.state import PipelineState

EXPECTED_COLUMNS = [
    "DataPeriod",
    "DataDate",
    "RosterDataDate",
    "AdjustmentsDataDate",
    "TerritoryID",
    "Hierarchy",
    "RepType",
    "EE ID",
    "DrawMonth",
    "Attainment",
    "Eligibility",
    "EligDrawPay",
    "LandCatchUpPay",
    "CatchUpPay",
]

INTERVAL_PAY_2026S2 = pl.DataFrame(
    {
        "DataPeriod": ["2026S2"] * 7,
        "Month": [1, 2, 3, 3, 4, 5, 6],
        "Draw": [3000, 3000, 7500, 10000, 6000, 3000, 0],
        "Draw Threshold": [0.10, 0.20, 0.325, 0.40, 0.55, 0.70, 0.85],
        "Bonus": [0, 0, 0, 0, 0, 0, 0],
        "Bonus Threshold": [0.0] * 7,
    }
)


def _make_config() -> Config:
    return Config(
        files=[],
        sftp=SftpConfig(
            host="localhost",
            port=22,
            base_path="/",
            csv_encoding="utf-8",
            csv_or_excel_cutoff=date(2026, 1, 1),
            infer_schema_length=100,
            truncate_ragged_lines=False,
        ),
        source_data=[],
        hierarchy=Hierarchy(territory=6, region=5, area=4, nation=3),
        sales_forces=[],
        itm_pdm=ItmPdmConfig(),
    )


def _run_scenario(
    roster_date: date,
    draw_rows: list[tuple[str, str, date, float, int]],
    elig_rows: list[tuple[str, int, str, date, float, float]],
    transfer_rows: list[tuple[str, date, str]] | None = None,
    paid_rows: list[tuple[date, str, int, str, float, str]] | None = None,
    rdtoad_rows: list[tuple[str, str]] | None = None,
    term_rows: list[tuple[str, date]] | None = None,
) -> tuple[pl.DataFrame, dict[tuple[int, str, str], tuple[float, float]]]:
    db = duckdb.connect(":memory:")
    try:
        state = PipelineState(
            db=db,
            config=_make_config(),
            sales_date=date(2026, 12, 4),
            roster_date=roster_date,
            adjustments_date=date(2026, 12, 4),
            sales_through=roster_date,
        )

        draw_df = pl.DataFrame(
            {
                "DataPeriod": ["2026S2"] * len(draw_rows),
                "DataDate": [date(2026, 12, 4)] * len(draw_rows),
                "RosterDataDate": [roster_date] * len(draw_rows),
                "TerritoryID": [r[0] for r in draw_rows],
                "EE ID": [r[1] for r in draw_rows],
                "RepType": ["Injectables"] * len(draw_rows),
                "DrawMonth": [r[2] for r in draw_rows],
                "CumulativeSales": [0.0] * len(draw_rows),
                "Goal": [1.0] * len(draw_rows),
                "Attainment": [0.5] * len(draw_rows),
                "DrawPay": [float(r[3]) for r in draw_rows],
                "BonusPay": [0.0] * len(draw_rows),
                "IntervalPay": [float(r[3]) for r in draw_rows],
                "Hierarchy": [r[4] for r in draw_rows],
                "AdjustmentsDataDate": [date(2026, 12, 4)] * len(draw_rows),
            }
        )

        elig_df = pl.DataFrame(
            {
                "DataPeriod": ["2026S2"] * len(elig_rows),
                "DataDate": [date(2026, 12, 4)] * len(elig_rows),
                "RosterDataDate": [roster_date] * len(elig_rows),
                "AdjustmentsDataDate": [date(2026, 12, 4)] * len(elig_rows),
                "TerritoryID": [r[0] for r in elig_rows],
                "Hierarchy": [r[1] for r in elig_rows],
                "RepType": ["Injectables"] * len(elig_rows),
                "EE ID": [r[2] for r in elig_rows],
                "DrawMonth": [r[3] for r in elig_rows],
                "Attainment": [0.5] * len(elig_rows),
                "LOAEligibility": [1.0] * len(elig_rows),
                "LOAStipend": [0.0] * len(elig_rows),
                "HireEligibility": [1.0] * len(elig_rows),
                "Eligibility": [float(r[4]) for r in elig_rows],
                "EligDrawPay": [float(r[5]) for r in elig_rows],
                "EligBonusPay": [0.0] * len(elig_rows),
                "EligIntervalPay": [float(r[5]) for r in elig_rows],
            }
        )

        t_rows = transfer_rows or []
        transfers_df = pl.DataFrame(
            {
                "EE ID": [r[0] for r in t_rows],
                "FullName": ["Test"] * len(t_rows),
                "Transfer Date": [r[1] for r in t_rows],
                "Action": ["Transfer"] * len(t_rows),
                "PeriodTransferDate": [r[1] for r in t_rows],
                "NewDays": [100] * len(t_rows),
                "NewTerritoryID": [r[2] for r in t_rows],
                "NewEligibility": [1.0] * len(t_rows),
                "OldTerritoryID": ["OLD"] * len(t_rows),
                "OldEligibility": [0.0] * len(t_rows),
                "DataPeriod": ["2026S2"] * len(t_rows),
            },
            schema={
                "EE ID": pl.String,
                "FullName": pl.String,
                "Transfer Date": pl.Date,
                "Action": pl.String,
                "PeriodTransferDate": pl.Date,
                "NewDays": pl.Int64,
                "NewTerritoryID": pl.String,
                "NewEligibility": pl.Float64,
                "OldTerritoryID": pl.String,
                "OldEligibility": pl.Float64,
                "DataPeriod": pl.String,
            },
        )

        p_rows = paid_rows or []
        paid_df = pl.DataFrame(
            {
                "PayDate": [r[0] for r in p_rows],
                "EE ID": [r[1] for r in p_rows],
                "FullName": ["Test"] * len(p_rows),
                "Hierarchy": [r[2] for r in p_rows],
                "PayType": [r[3] for r in p_rows],
                "Amount": [float(r[4]) for r in p_rows],
                "DataPeriod": ["2026S2"] * len(p_rows),
                "TerritoryID": [r[5] for r in p_rows],
            },
            schema={
                "PayDate": pl.Date,
                "EE ID": pl.String,
                "FullName": pl.String,
                "Hierarchy": pl.Int64,
                "PayType": pl.String,
                "Amount": pl.Float64,
                "DataPeriod": pl.String,
                "TerritoryID": pl.String,
            },
        )

        m_rows = rdtoad_rows or []
        rdtoad_df = pl.DataFrame(
            {
                "AreaID": [r[0] for r in m_rows],
                "RegionID": [r[1] for r in m_rows],
                "DataPeriod": ["2026S2"] * len(m_rows),
            },
            schema={"AreaID": pl.String, "RegionID": pl.String, "DataPeriod": pl.String},
        )

        tm_rows = term_rows or []
        terms_df = pl.DataFrame(
            {
                "EmpID": [r[0] for r in tm_rows],
                "Term Date": [r[1] for r in tm_rows],
                "DataPeriod": ["2026S2"] * len(tm_rows),
            },
            schema={"EmpID": pl.String, "Term Date": pl.Date, "DataPeriod": pl.String},
        )

        state.register("IntervalPay", INTERVAL_PAY_2026S2)
        state.register("ValidDrawPayout", draw_df)
        state.register("ValidEligDrawPayout", elig_df)
        state.register("ValidTransfer", transfers_df)
        state.register("Paid", paid_df)
        state.register("RDtoAD", rdtoad_df)
        state.register("Terminations", terms_df)

        result = calculate_catchup(state)
        assert result.columns == EXPECTED_COLUMNS, f"Unexpected columns: {result.columns}"

        lookup = {
            (int(r["Hierarchy"]), str(r["TerritoryID"]), str(r["EE ID"])): (
                round(float(r["LandCatchUpPay"]), 2),
                round(float(r["CatchUpPay"]), 2),
            )
            for r in result.iter_rows(named=True)
        }
        return result, lookup
    finally:
        db.close()


def test_1a_tm_loa_gap_territory_hits_sep() -> None:
    """TM on LOA Aug-Sep, territory hits Sep -> RD/AD get Jul+Aug ($8,520), TM gets $0."""
    _, out = _run_scenario(
        roster_date=date(2026, 9, 30),
        draw_rows=[
            ("TT1010101", "1001", date(2026, 7, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 8, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 9, 1), 7500, 6),
            ("TT1010100", "2001", date(2026, 7, 1), 0, 5),
            ("TT1010100", "2001", date(2026, 8, 1), 0, 5),
            ("TT1010100", "2001", date(2026, 9, 1), 7500 * 1.42, 5),
            ("TT1010000", "3001", date(2026, 7, 1), 0, 4),
            ("TT1010000", "3001", date(2026, 8, 1), 0, 4),
            ("TT1010000", "3001", date(2026, 9, 1), 7500 * 1.42, 4),
        ],
        elig_rows=[
            ("TT1010101", 6, "1001", date(2026, 7, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 8, 1), 0.0, 0),
            ("TT1010101", 6, "1001", date(2026, 9, 1), 0.0, 0),
            ("TT1010100", 5, "2001", date(2026, 7, 1), 1.0, 0),
            ("TT1010100", 5, "2001", date(2026, 8, 1), 1.0, 0),
            ("TT1010100", 5, "2001", date(2026, 9, 1), 1.0, 7500 * 1.42),
            ("TT1010000", 4, "3001", date(2026, 7, 1), 1.0, 0),
            ("TT1010000", 4, "3001", date(2026, 8, 1), 1.0, 0),
            ("TT1010000", 4, "3001", date(2026, 9, 1), 1.0, 7500 * 1.42),
        ],
        paid_rows=[
            (date(2026, 7, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
            (date(2026, 8, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
        ],
        rdtoad_rows=[("TT1010000", "TT1010100")],
    )
    assert out[(6, "TT1010101", "1001")] == (6000.0, 0.0)
    assert out[(5, "TT1010100", "2001")] == (8520.0, 8520.0)
    assert out[(4, "TT1010000", "3001")] == (8520.0, 8520.0)


def test_1b_tm_returns_oct_and_hits() -> None:
    """TM returns Oct & hits -> TM gets Jul ($3,000), RD/AD get $0."""
    _, out = _run_scenario(
        roster_date=date(2026, 10, 31),
        draw_rows=[
            ("TT1010101", "1001", date(2026, 7, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 8, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 9, 1), 7500, 6),
            ("TT1010101", "1001", date(2026, 10, 1), 6000, 6),
            ("TT1010100", "2001", date(2026, 7, 1), 0, 5),
            ("TT1010100", "2001", date(2026, 8, 1), 0, 5),
            ("TT1010100", "2001", date(2026, 9, 1), 7500 * 1.42, 5),
            ("TT1010100", "2001", date(2026, 10, 1), 6000 * 1.42, 5),
            ("TT1010000", "3001", date(2026, 7, 1), 0, 4),
            ("TT1010000", "3001", date(2026, 8, 1), 0, 4),
            ("TT1010000", "3001", date(2026, 9, 1), 7500 * 1.42, 4),
            ("TT1010000", "3001", date(2026, 10, 1), 6000 * 1.42, 4),
        ],
        elig_rows=[
            ("TT1010101", 6, "1001", date(2026, 7, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 8, 1), 0.0, 0),
            ("TT1010101", 6, "1001", date(2026, 9, 1), 0.0, 0),
            ("TT1010101", 6, "1001", date(2026, 10, 1), 1.0, 6000),
            ("TT1010100", 5, "2001", date(2026, 7, 1), 1.0, 0),
            ("TT1010100", 5, "2001", date(2026, 8, 1), 1.0, 0),
            ("TT1010100", 5, "2001", date(2026, 9, 1), 1.0, 7500 * 1.42),
            ("TT1010100", 5, "2001", date(2026, 10, 1), 1.0, 6000 * 1.42),
            ("TT1010000", 4, "3001", date(2026, 7, 1), 1.0, 0),
            ("TT1010000", 4, "3001", date(2026, 8, 1), 1.0, 0),
            ("TT1010000", 4, "3001", date(2026, 9, 1), 1.0, 7500 * 1.42),
            ("TT1010000", 4, "3001", date(2026, 10, 1), 1.0, 6000 * 1.42),
        ],
        paid_rows=[
            (date(2026, 7, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
            (date(2026, 8, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
            (date(2026, 9, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
        ],
        rdtoad_rows=[("TT1010000", "TT1010100")],
    )
    assert out[(6, "TT1010101", "1001")] == (0.0, 3000.0)
    assert out[(5, "TT1010100", "2001")] == (0.0, 0.0)
    assert out[(4, "TT1010000", "3001")] == (0.0, 0.0)


def test_2_paid_lag_fallback_and_m3_10k_cap() -> None:
    """Paid lag fallback (Oct missing) + M3 $10k draw capped at $7.5k base draw."""
    _, out = _run_scenario(
        roster_date=date(2026, 11, 30),
        draw_rows=[
            ("TT1010101", "1001", date(2026, 7, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 8, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 9, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 10, 1), 6000, 6),
            ("TT1010101", "1001", date(2026, 11, 1), 3000, 6),
            ("TT1010102", "1002", date(2026, 7, 1), 0, 6),
            ("TT1010102", "1002", date(2026, 8, 1), 0, 6),
            ("TT1010102", "1002", date(2026, 9, 1), 7500, 6),
            ("TT1010102", "1002", date(2026, 10, 1), 0, 6),
            ("TT1010102", "1002", date(2026, 11, 1), 3000, 6),
        ],
        elig_rows=[
            ("TT1010101", 6, "1001", date(2026, 7, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 8, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 9, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 10, 1), 1.0, 6000),
            ("TT1010101", 6, "1001", date(2026, 11, 1), 1.0, 3000),
            ("TT1010102", 6, "1002", date(2026, 7, 1), 1.0, 0),
            ("TT1010102", 6, "1002", date(2026, 8, 1), 1.0, 0),
            ("TT1010102", 6, "1002", date(2026, 9, 1), 1.0, 7500),
            ("TT1010102", 6, "1002", date(2026, 10, 1), 1.0, 0),
            ("TT1010102", 6, "1002", date(2026, 11, 1), 1.0, 3000),
        ],
        paid_rows=[
            (date(2026, 7, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
            (date(2026, 8, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
            (date(2026, 9, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
            (date(2026, 9, 1), "1002", 6, "IntervalDraw", 10000, "TT1010102"),
            (date(2026, 9, 1), "1002", 6, "IntervalCatchUp", 6000, "TT1010102"),
        ],
    )
    assert out[(6, "TT1010101", "1001")] == (0.0, 0.0)
    assert out[(6, "TT1010102", "1002")] == (6000.0, 6000.0)


def test_3_transfers_and_old_territory_paid_excluded() -> None:
    """1st-of-month vs mid-month transfer cutoffs + old-territory Paid excluded."""
    _, out = _run_scenario(
        roster_date=date(2026, 10, 31),
        draw_rows=[
            ("TT1010101", "1001", date(2026, 7, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 8, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 9, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 10, 1), 6000, 6),
            ("TT1010102", "1002", date(2026, 7, 1), 0, 6),
            ("TT1010102", "1002", date(2026, 8, 1), 0, 6),
            ("TT1010102", "1002", date(2026, 9, 1), 0, 6),
            ("TT1010102", "1002", date(2026, 10, 1), 6000, 6),
        ],
        elig_rows=[
            ("TT1010101", 6, "1001", date(2026, 7, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 8, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 9, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 10, 1), 1.0, 6000),
            ("TT1010102", 6, "1002", date(2026, 7, 1), 1.0, 0),
            ("TT1010102", 6, "1002", date(2026, 8, 1), 1.0, 0),
            ("TT1010102", 6, "1002", date(2026, 9, 1), 1.0, 0),
            ("TT1010102", 6, "1002", date(2026, 10, 1), 1.0, 6000),
        ],
        transfer_rows=[
            ("1001", date(2026, 9, 1), "TT1010101"),
            ("1002", date(2026, 9, 15), "TT1010102"),
        ],
        paid_rows=[
            (date(2026, 7, 1), "1001", 6, "IntervalDraw", 3000, "OLD"),
            (date(2026, 8, 1), "1001", 6, "IntervalDraw", 3000, "OLD"),
            (date(2026, 9, 1), "1001", 6, "IntervalDraw", 0, "TT1010101"),
        ],
    )
    assert out[(6, "TT1010101", "1001")] == (13500.0, 7500.0)
    assert out[(6, "TT1010102", "1002")] == (13500.0, 0.0)


def test_4_rd_prorated_and_loa_under_active_ad() -> None:
    """RD prorated Jul (0.5) & LOA Aug (0.0) under active AD -> AD unaffected."""
    _, out = _run_scenario(
        roster_date=date(2026, 9, 30),
        draw_rows=[
            ("TT1010101", "1001", date(2026, 7, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 8, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 9, 1), 7500, 6),
            ("TT1010100", "2001", date(2026, 7, 1), 0, 5),
            ("TT1010100", "2001", date(2026, 8, 1), 0, 5),
            ("TT1010100", "2001", date(2026, 9, 1), 7500 * 1.42, 5),
            ("TT1010000", "3001", date(2026, 7, 1), 0, 4),
            ("TT1010000", "3001", date(2026, 8, 1), 0, 4),
            ("TT1010000", "3001", date(2026, 9, 1), 7500 * 1.42, 4),
        ],
        elig_rows=[
            ("TT1010101", 6, "1001", date(2026, 7, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 8, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 9, 1), 1.0, 7500),
            ("TT1010100", 5, "2001", date(2026, 7, 1), 0.5, 0),
            ("TT1010100", 5, "2001", date(2026, 8, 1), 0.0, 0),
            ("TT1010100", 5, "2001", date(2026, 9, 1), 1.0, 7500 * 1.42),
            ("TT1010000", 4, "3001", date(2026, 7, 1), 1.0, 0),
            ("TT1010000", 4, "3001", date(2026, 8, 1), 1.0, 0),
            ("TT1010000", 4, "3001", date(2026, 9, 1), 1.0, 7500 * 1.42),
        ],
        rdtoad_rows=[("TT1010000", "TT1010100")],
    )
    assert out[(5, "TT1010100", "2001")] == (8520.0, 2130.0)
    assert out[(4, "TT1010000", "3001")] == (8520.0, 8520.0)


def test_5_month_6_all_zero() -> None:
    """Month 6 (2026-12-31) -> all LandCatchUpPay & CatchUpPay = 0."""
    _, out = _run_scenario(
        roster_date=date(2026, 12, 31),
        draw_rows=[
            ("TT1010101", "1001", date(2026, 11, 1), 0, 6),
            ("TT1010101", "1001", date(2026, 12, 1), 3000, 6),
            ("TT1010100", "2001", date(2026, 11, 1), 0, 5),
            ("TT1010100", "2001", date(2026, 12, 1), 3000 * 1.42, 5),
            ("TT1010000", "3001", date(2026, 11, 1), 0, 4),
            ("TT1010000", "3001", date(2026, 12, 1), 3000 * 1.42, 4),
        ],
        elig_rows=[
            ("TT1010101", 6, "1001", date(2026, 11, 1), 1.0, 0),
            ("TT1010101", 6, "1001", date(2026, 12, 1), 1.0, 3000),
            ("TT1010100", 5, "2001", date(2026, 11, 1), 1.0, 0),
            ("TT1010100", 5, "2001", date(2026, 12, 1), 1.0, 3000 * 1.42),
            ("TT1010000", 4, "3001", date(2026, 11, 1), 1.0, 0),
            ("TT1010000", 4, "3001", date(2026, 12, 1), 1.0, 3000 * 1.42),
        ],
        rdtoad_rows=[("TT1010000", "TT1010100")],
    )
    assert all(v == (0.0, 0.0) for v in out.values())


def test_6_shared_territory_fixed_divisor_and_terminated_manager() -> None:
    """Shared territory (LU1030410), Area LU1030000 / 5.0 fixed divisor, and terminated RD."""
    df, out = _run_scenario(
        roster_date=date(2026, 8, 31),
        draw_rows=[
            # Shared territory LU1030410 (2 TMs) misses Jul, hits Aug -> LandCU = $3,000 each
            ("LU1030410", "802333", date(2026, 7, 1), 0, 6),
            ("LU1030410", "802333", date(2026, 8, 1), 3000, 6),
            ("LU1030410", "802734", date(2026, 7, 1), 0, 6),
            ("LU1030410", "802734", date(2026, 8, 1), 3000, 6),
            # Other territory in region hits Jul & Aug -> LandCU = $0
            ("LU1030401", "1003", date(2026, 7, 1), 3000, 6),
            ("LU1030401", "1003", date(2026, 8, 1), 3000, 6),
            # Region LU1030400 (3 territory rows -> avg LandCU = 2000 * 1.42 = 2840.0)
            ("LU1030400", "2001", date(2026, 7, 1), 1420, 5),
            ("LU1030400", "2001", date(2026, 8, 1), 4260, 5),
            # Area LU1030000 (1 region row -> fixed divisor 5.0 -> 2840.0 / 5.0 = 568.0)
            ("LU1030000", "3001", date(2026, 7, 1), 284, 4),
            ("LU1030000", "3001", date(2026, 8, 1), 852, 4),
        ],
        elig_rows=[
            ("LU1030410", 6, "802333", date(2026, 7, 1), 1.0, 0),
            ("LU1030410", 6, "802333", date(2026, 8, 1), 1.0, 3000),
            # Second TM on shared territory was on LOA in Jul -> CatchUpPay = $0
            ("LU1030410", 6, "802734", date(2026, 7, 1), 0.0, 0),
            ("LU1030410", 6, "802734", date(2026, 8, 1), 1.0, 3000),
            ("LU1030401", 6, "1003", date(2026, 7, 1), 1.0, 3000),
            ("LU1030401", 6, "1003", date(2026, 8, 1), 1.0, 3000),
            # RD terminated mid-August (2026-08-15 > 2026-08-01) -> Eligibility = 0, CatchUpPay = 0
            ("LU1030400", 5, "2001", date(2026, 7, 1), 1.0, 1420),
            ("LU1030400", 5, "2001", date(2026, 8, 1), 1.0, 0),
            # AD active -> unaffected by RD termination, uses fixed divisor 5.0
            ("LU1030000", 4, "3001", date(2026, 7, 1), 1.0, 284),
            ("LU1030000", 4, "3001", date(2026, 8, 1), 1.0, 852),
        ],
        rdtoad_rows=[("LU1030000", "LU1030400")],
        term_rows=[("2001", date(2026, 8, 15))],
    )
    assert out[(6, "LU1030410", "802333")] == (3000.0, 3000.0)
    assert out[(6, "LU1030410", "802734")] == (3000.0, 0.0)
    assert out[(6, "LU1030401", "1003")] == (0.0, 0.0)
    assert out[(5, "LU1030400", "2001")] == (2840.0, 0.0)
    assert out[(4, "LU1030000", "3001")] == (568.0, 568.0)

    rd_row = df.filter(pl.col("EE ID") == "2001")
    assert rd_row["Eligibility"].item() == 0.0


def test_7_joy_mcarthur_july_2026_loa_exclusion() -> None:
    """Joy McArthur (801169) is excluded from July 2026 catch-up in 2026S2 despite Eligibility = 1."""
    _, out = _run_scenario(
        roster_date=date(2026, 8, 31),
        draw_rows=[
            ("LU1020207", "801169", date(2026, 7, 1), 0, 6),
            ("LU1020207", "801169", date(2026, 8, 1), 3000, 6),
        ],
        elig_rows=[
            ("LU1020207", 6, "801169", date(2026, 7, 1), 1.0, 0),
            ("LU1020207", 6, "801169", date(2026, 8, 1), 1.0, 3000),
        ],
    )
    assert out[(6, "LU1020207", "801169")] == (3000.0, 0.0)


def main() -> None:
    tests = [
        test_1a_tm_loa_gap_territory_hits_sep,
        test_1b_tm_returns_oct_and_hits,
        test_2_paid_lag_fallback_and_m3_10k_cap,
        test_3_transfers_and_old_territory_paid_excluded,
        test_4_rd_prorated_and_loa_under_active_ad,
        test_5_month_6_all_zero,
        test_6_shared_territory_fixed_divisor_and_terminated_manager,
        test_7_joy_mcarthur_july_2026_loa_exclusion,
    ]
    for fn in tests:
        fn()
        print(f"  [PASS] {fn.__name__}")
    print(f"\nALL {len(tests)} CATCH-UP UNIT TESTS PASSED.")


if __name__ == "__main__":
    main()
