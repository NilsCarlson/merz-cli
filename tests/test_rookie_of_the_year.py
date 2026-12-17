"""Synthetic unit tests for Rookie of the Year (ROOKIE_OF_THE_YEAR_CALCULATION_SPEC.md)."""

from __future__ import annotations

from datetime import date

import duckdb
import polars as pl

from merz_cli.config import Config, Hierarchy, ItmPdmConfig, SftpConfig
from merz_cli.engine.itm_pdm.rookie_of_the_year import calculate_rookie_of_the_year
from merz_cli.engine.itm_pdm.state import PipelineState

EXPECTED_ROY_COLUMNS = [
    "DataDate",
    "RosterDataDate",
    "DataPeriod",
    "TerritoryID",
    "EE ID",
    "RookieEntryDate",
    "EntryType",
    "Eligibility",
    "RepType",
    "Hierarchy",
    "RankingGroup",
    "Volume",
    "Goal",
    "Attainment",
    "VolumeRank",
    "AttainmentRank",
    "Score",
    "Rank",
    "Qualify",
]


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


def _base_state(
    roster_date: date,
    pclub_rows: list[dict],
    sr_rows: list[dict],
    cap_sales: pl.DataFrame | None = None,
    loas: pl.DataFrame | None = None,
    hist_loas: pl.DataFrame | None = None,
    audit: pl.DataFrame | None = None,
    overrides: pl.DataFrame | None = None,
) -> PipelineState:
    db = duckdb.connect(":memory:")
    state = PipelineState(
        db=db,
        config=_make_config(),
        sales_date=roster_date,
        roster_date=roster_date,
        adjustments_date=roster_date,
        sales_through=roster_date,
    )
    state.register("ValidPresidentsClub", pl.DataFrame(pclub_rows))
    state.register("SalesRoster", pl.DataFrame(sr_rows))
    state.register(
        "CAPITAL_CTMUniformGoals",
        pl.DataFrame(
            {
                "FiscalYear": [2027, 2027, 2027, 2027],
                "FiscalQuarter": [1, 2, 3, 4],
                "Goal": [250_000.0, 562_500.0, 312_500.0, 625_000.0],
            }
        ),
    )
    if cap_sales is not None:
        state.register("CAPITAL_Sales", cap_sales)
    state.register(
        "NewHires",
        pl.DataFrame(schema={"EmpID": pl.String, "Hire Date": pl.Date}),
    )
    state.register(
        "ValidTransfer",
        pl.DataFrame(
            schema={
                "EE ID": pl.String,
                "Transfer Date": pl.Date,
                "Action": pl.String,
                "OldTerritoryID": pl.String,
            }
        ),
    )
    state.register(
        "Transfers",
        pl.DataFrame(
            schema={
                "EmpID": pl.String,
                "Transfer Date": pl.Date,
                "Action": pl.String,
                "Old Territory ID": pl.String,
            }
        ),
    )
    state.register(
        "ValidLoa",
        loas
        if loas is not None
        else pl.DataFrame(
            schema={
                "EE ID": pl.String,
                "LOA Start": pl.Date,
                "FYLOADays": pl.Int64,
                "DataPeriod": pl.String,
            }
        ),
    )
    if hist_loas is not None:
        state.register("HistoricalLoa", hist_loas)
    state.register(
        "Terminations",
        pl.DataFrame(schema={"EmpID": pl.String, "Term Date": pl.Date}),
    )
    if audit is not None:
        state.register("RosterAuditChange", audit)
    if overrides is not None:
        state.register("RookieOfTheYearOverrides", overrides)
    return state


def test_cutoffs_multi_loa_rehire_ctm_lag_and_schema() -> None:
    """First-Monday Oct cutoff, multi-LOA >= 91, rehire disqualifier, CTM NULL lag masking, and exact 19-col schema."""
    roster_date = date(2026, 11, 30)
    # FY27 cutoffs: PriorFYCutoff = 2025-10-06, CurrentFYCutoff = 2026-10-05
    pclub_rows = [
        {"TerritoryID": "LU1010101", "EE ID": "R1", "RepType": "Injectables", "Hierarchy": 6, "Volume": 500_000.0, "Goal": 400_000.0, "Attainment": 1.25},
        {"TerritoryID": "LU1010102", "EE ID": "R2", "RepType": "Injectables", "Hierarchy": 6, "Volume": 600_000.0, "Goal": 500_000.0, "Attainment": 1.20},
        {"TerritoryID": "LU1010103", "EE ID": "R3_POST", "RepType": "Injectables", "Hierarchy": 6, "Volume": 900_000.0, "Goal": 500_000.0, "Attainment": 1.80},
        {"TerritoryID": "LU1010104", "EE ID": "R4_LOA91", "RepType": "Injectables", "Hierarchy": 6, "Volume": 950_000.0, "Goal": 500_000.0, "Attainment": 1.90},
        {"TerritoryID": "LU1010105", "EE ID": "R5_REHIRE", "RepType": "Injectables", "Hierarchy": 6, "Volume": 990_000.0, "Goal": 500_000.0, "Attainment": 1.98},
    ]
    sr_rows = [
        {"DataDate": roster_date, "TerritoryID": "LU1010101", "TerritoryName": "T1", "TBMID": "R1", "TBMDateHired": "2026-10-05", "BusinessUnit": "Injectables"},
        {"DataDate": roster_date, "TerritoryID": "LU1010102", "TerritoryName": "T2", "TBMID": "R2", "TBMDateHired": "2025-10-07", "BusinessUnit": "Injectables"},
        {"DataDate": roster_date, "TerritoryID": "LU1010103", "TerritoryName": "T3", "TBMID": "R3_POST", "TBMDateHired": "2026-10-06", "BusinessUnit": "Injectables"},
        {"DataDate": roster_date, "TerritoryID": "LU1010104", "TerritoryName": "T4", "TBMID": "R4_LOA91", "TBMDateHired": "2026-01-15", "BusinessUnit": "Injectables"},
        {"DataDate": roster_date, "TerritoryID": "LU1010105", "TerritoryName": "T5", "TBMID": "R5_REHIRE", "TBMDateHired": "2026-02-01", "BusinessUnit": "Injectables"},
        {"DataDate": roster_date, "TerritoryID": "LU1030501", "TerritoryName": "CTM West", "TBMID": "C1", "TBMDateHired": "2026-03-01", "BusinessUnit": "Capital"},
        {"DataDate": roster_date, "TerritoryID": "LU1030502", "TerritoryName": "CSS West", "TBMID": "CSS1", "TBMDateHired": "2026-03-01", "BusinessUnit": "Capital"},
    ]
    loas = pl.DataFrame(
        {
            "EE ID": ["R4_LOA91", "R4_LOA91"],
            "LOA Start": [date(2026, 7, 1), date(2026, 9, 1)],
            "FYLOADays": [45, 46],  # sum = 91 -> disqualified
            "DataPeriod": ["2026S2", "2026S2"],
        }
    )
    audit = pl.DataFrame(
        {
            "Employee Number": ["R5_REHIRE"],
            "EffectiveDate": [date(2026, 2, 1)],
            "PreviousJobCode": ["INTERMGR"],
            "JobCode": ["INTERMGR"],
            "PreviousStatus": ["T"],
            "Status": ["A"],
        }
    )
    # No CAPITAL_Sales for 2026-11-01 -> CTM-ROY masked to NULL
    state = _base_state(roster_date, pclub_rows, sr_rows, cap_sales=None, loas=loas, audit=audit)
    try:
        df = calculate_rookie_of_the_year(state)
        assert df.columns == EXPECTED_ROY_COLUMNS, f"Schema mismatch: {df.columns}"
        by_id = {r["EE ID"]: r for r in df.to_dicts()}

        # CSS excluded completely
        assert "CSS1" not in by_id
        # R1 (Oct 5 = First Monday) and R2 (Oct 7 prior FY) eligible; R1 has higher attainment (score 0.2*2+0.8*1=1.2 vs 0.2*1+0.8*2=1.8)
        assert by_id["R1"]["Eligibility"] == 1 and by_id["R1"]["Rank"] == 1 and by_id["R1"]["Qualify"] == 1
        assert by_id["R2"]["Eligibility"] == 1 and by_id["R2"]["Rank"] == 2 and by_id["R2"]["Qualify"] == 0
        # Post-cutoff, 91-day LOA, and rehire retained with Eligibility=0, NULL ranks, Qualify=0
        for bad_id in ("R3_POST", "R4_LOA91", "R5_REHIRE"):
            assert by_id[bad_id]["Eligibility"] == 0
            assert by_id[bad_id]["Rank"] is None
            assert by_id[bad_id]["Qualify"] == 0
        # CTM-ROY lagged -> Goal populated ($812,500), Volume/Attainment/Ranks NULL, Qualify=0
        assert by_id["C1"]["Eligibility"] == 1
        assert by_id["C1"]["Goal"] == 812_500.0
        assert by_id["C1"]["Volume"] is None
        assert by_id["C1"]["Rank"] is None
        assert by_id["C1"]["Qualify"] == 0
    finally:
        state.db.close()


def test_june_fy_end_tiebreaker_and_100pct_floor() -> None:
    """June S1 #1 tie breaks by Volume DESC and requires Attainment >= 1.0 (no move-up if #1 < 1.0)."""
    roster_date = date(2027, 6, 30)
    # Two ITM rookies tied on Score=1.5? Wait: VolRank/AttRank:
    # A: Vol=900k (VR=1), Att=0.95 (AR=2) -> Score = 0.2*1 + 0.8*2 = 1.8
    # B: Vol=800k (VR=2), Att=0.98 (AR=1) -> Score = 0.2*2 + 0.8*1 = 1.2 (not tied)
    # Tie on Score: both VR=1, AR=1? No, 3 rookies:
    # A: Vol=900k (VR=1), Att=0.95 (AR=2) -> 1.8; B: Vol=500k (VR=3), Att=1.05 (AR=1) -> 1.4
    # Exact tie at Score=1.0? Both Vol=900k and Att=0.95 -> both < 1.0 -> Qualify=0!
    # Better: Test 1: ITM-ROY #1 has Att=0.95 (< 1.0), #2 has Att=1.05? Wait if #2 has higher Att, let's test both:
    # ITM-ROY: A (Vol=1M, Att=0.95 -> VR=1, AR=1, Score=1.0) -> < 1.0 -> Qualify=0 (no winner!)
    # PDM-ROY: P1 (Vol=900k, Att=1.10) & P2 (Vol=900k? no, to tie Score at #1:
    #   need 5 reps or 1.2=0.2*2+0.8*1 vs 0.2*6+0.8*0 impossible; only way two distinct (VR, AR) tie on 0.2*VR+0.8*AR
    #   is VR diff = 4, AR diff = 1: e.g. P1 (VR=1, AR=2 -> 1.8) vs P2 (VR=5, AR=1 -> 1.8)!
    pclub_rows = [
        {"TerritoryID": "LU1010101", "EE ID": "ITM1", "RepType": "Injectables", "Hierarchy": 6, "Volume": 1_000_000.0, "Goal": 1_100_000.0, "Attainment": 0.909},
        # PDM-ROY 5 rookies: P1 (VR=1, AR=2 -> 1.8), P2 (VR=5, AR=1 -> 1.8) -> tied at min Score 1.8; June breaks by Volume DESC -> P1 wins!
        {"TerritoryID": "LU1030101", "EE ID": "P1", "RepType": "PDS", "Hierarchy": 6, "Volume": 500_000.0, "Goal": 450_000.0, "Attainment": 1.111},
        {"TerritoryID": "LU1030102", "EE ID": "P2", "RepType": "PDS", "Hierarchy": 6, "Volume": 100_000.0, "Goal": 80_000.0, "Attainment": 1.250},
        {"TerritoryID": "LU1030103", "EE ID": "P3", "RepType": "PDS", "Hierarchy": 6, "Volume": 400_000.0, "Goal": 400_000.0, "Attainment": 1.000},
        {"TerritoryID": "LU1030104", "EE ID": "P4", "RepType": "PDS", "Hierarchy": 6, "Volume": 300_000.0, "Goal": 310_000.0, "Attainment": 0.968},
        {"TerritoryID": "LU1030105", "EE ID": "P5", "RepType": "PDS", "Hierarchy": 6, "Volume": 200_000.0, "Goal": 220_000.0, "Attainment": 0.909},
    ]
    sr_rows = [
        {"DataDate": roster_date, "TerritoryID": r["TerritoryID"], "TerritoryName": r["TerritoryID"], "TBMID": r["EE ID"], "TBMDateHired": "2026-08-01", "BusinessUnit": r["RepType"]}
        for r in pclub_rows
    ]
    state = _base_state(roster_date, pclub_rows, sr_rows)
    try:
        df = calculate_rookie_of_the_year(state)
        by_id = {r["EE ID"]: r for r in df.to_dicts()}
        # ITM1 is Rank 1 but Attainment 0.909 < 1.0 -> Qualify = 0
        assert by_id["ITM1"]["Rank"] == 1 and by_id["ITM1"]["Qualify"] == 0
        # P1 & P2 tied on Score=1.8; June tie-breaker uses Volume DESC -> P1 wins (#1, Qualify=1), P2 is #2 (Qualify=0)
        assert by_id["P1"]["Score"] == 1.8 and by_id["P2"]["Score"] == 1.8
        assert by_id["P1"]["Rank"] == 1 and by_id["P1"]["Qualify"] == 1
        assert by_id["P2"]["Rank"] == 2 and by_id["P2"]["Qualify"] == 0
    finally:
        state.db.close()


if __name__ == "__main__":
    test_cutoffs_multi_loa_rehire_ctm_lag_and_schema()
    print("  [PASS] test_cutoffs_multi_loa_rehire_ctm_lag_and_schema")
    test_june_fy_end_tiebreaker_and_100pct_floor()
    print("  [PASS] test_june_fy_end_tiebreaker_and_100pct_floor")
    print("\nALL ROOKIE OF THE YEAR UNIT TESTS PASSED.")
