"""Unit tests for Phase 3a (prepare_capital_sales_for_db) and Phase 3b (calculate_presidents_club + format_presidents_club)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
import polars as pl

from merz_cli.cli.capital.save_results import (
    CAPITAL_SALES_COLUMNS,
    prepare_capital_sales_for_db,
)
from merz_cli.config import (
    Config,
    Hierarchy,
    ItmPdmConfig,
    SalesForce,
    SftpConfig,
)
from merz_cli.engine.itm_pdm.payout_format import format_presidents_club
from merz_cli.engine.itm_pdm.presidents_club import calculate_presidents_club
from merz_cli.engine.itm_pdm.state import PipelineState

CAPITAL_OCT_XLSX = Path(
    "/home/nils/merz/db/capital/2026-10/"
    "FY27 Device Incentive Compensation IN PROCESS v.01 - NO PASS.xlsx"
)

EXPECTED_PCLUB_COLUMNS = [
    "DataDate",
    "RosterDataDate",
    "DataPeriod",
    "TerritoryID",
    "EE ID",
    "Eligibility",
    "RepType",
    "Hierarchy",
    "Volume",
    "Goal",
    "Attainment",
    "LandVolumeRank",
    "LandAttainmentRank",
    "VolumeRank",
    "AttainmentRank",
    "LandScore",
    "Score",
    "LandRank",
    "Rank",
    "Qualify",
    "RankingGroup",
]


def _make_config() -> Config:
    return Config(
        files=[],
        sftp=SftpConfig(
            host="",
            port=22,
            base_path="",
            csv_encoding="utf-8",
            csv_or_excel_cutoff="2026-01-15",
            infer_schema_length=10000,
            truncate_ragged_lines=True,
        ),
        hierarchy=Hierarchy(territory=6, region=5, area=4, nation=3),
        sales_forces=[
            SalesForce(name="PDM", official_name="Portfolio Development Manager", value="PDS"),
            SalesForce(name="ITM", official_name="Injectables Territory Manager", value="Injectables"),
        ],
        itm_pdm=ItmPdmConfig(),
        source_data=[],
    )


def _build_synthetic_state(
    roster_date: date,
    capital_sales: pl.DataFrame | None = None,
    manual_perf: pl.DataFrame | None = None,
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

    # Minimal ValidReportRoster: 2 ITM TMs, 2 PDM TMs (shared LU1030410), 1 ITM RD, 4 PDM RDs, 3 ITM ADs, 1 PDM AD (Carla)
    report_roster = pl.DataFrame(
        {
            "TerritoryID": [
                "LU1010101", "LU2010101", "LU2020101",
                "LU1030101", "LU1030201", "LU1030301", "LU1030410", "LU1030410",
                "LU1010100", "LU2010100", "LU2020100",
                "LU1030100", "LU1030200", "LU1030300", "LU1030400",
                "LU1010000", "LU2010000", "LU2020000", "LU1030000",
            ],
            "TerritoryName": [
                "New England", "Gulf TM", "LA TM",
                "NE PDM", "SC PDM", "GL PDM", "Whittier-OC-Shared", "Whittier-OC-Shared",
                "NORTHEAST REGION", "GULF COAST REGION", "WEST REGION",
                "NORTH ATLANTIC", "SOUTH CENTRAL", "GREAT LAKES", "WEST COAST",
                "EAST", "CENTRAL", "WEST", "PDS - CAPITAL",
            ],
            "FullName": [
                "ITM Rep 1", "ITM Rep 2", "ITM Rep 3",
                "PDM Rep 1", "PDM Rep 2", "PDM Rep 3", "Kathy Habert", "Heather Banes",
                "ITM RD 1", "ITM RD 2", "ITM RD 3",
                "Jess Kuhl", "Nicole Fratianne", "Kandise Belsher", "Ali Suhadolnik",
                "Neil Topkin", "Jordan Loftus", "Linda Matthews", "Carla Dolomont",
            ],
            "EE ID": [
                "100001", "100002", "100003",
                "200001", "200002", "200003", "802333", "802734",
                "300001", "300002", "300003",
                "801869", "802889", "900076", "802127",
                "801537", "801813", "910048", "910020",
            ],
            "RepType": [
                "Injectables", "Injectables", "Injectables",
                "PDS", "PDS", "PDS", "PDS", "PDS",
                "Injectables", "Injectables", "Injectables",
                "PDS", "PDS", "PDS", "PDS",
                "Injectables", "Injectables", "Injectables", "PDS",
            ],
            "Hierarchy": [
                6, 6, 6,
                6, 6, 6, 6, 6,
                5, 5, 5,
                5, 5, 5, 5,
                4, 4, 4, 4,
            ],
            "HireDate": [date(2020, 1, 1)] * 19,
        }
    )
    state.register("ValidReportRoster", report_roster)

    # SalesRoster includes Capital RDs (rolling up to Carla's LU1030000) and Tom Maxwell (LU3000000)
    sales_roster = pl.DataFrame(
        {
            "BusinessUnit": ["Capital", "Capital", "CORPORATE ACCOUNTS"],
            "RegionID": ["LU1030500", "LU1030600", None],
            "RegionName": ["EAST Capital RD", "WEST Capital RD", None],
            "RBM": ["Tisha Gibson", "Nicole Ketaily", None],
            "RBMID": ["801651", "802985", None],
            "Division": ["LU1030000", "LU1030000", "LU3100000"],
            "Area": ["LU1000000", "LU1000000", "LU3000000"],
            "AreaName": ["EAST", "EAST", "CORPORATE ACCOUNTS"],
            "ABM": ["Christopher VanDyk", "Christopher VanDyk", "Tom Maxwell"],
            "ABMID": ["803406", "803406", "801087"],
        }
    )
    state.register("SalesRoster", sales_roster)

    # Territory-level sales & goals so PDM RDs and ADs match October-like magnitudes
    sales = pl.DataFrame(
        {
            "UniqueKey": [f"K{i}" for i in range(7)],
            "TerritoryID": [
                "LU1010101", "LU2010101", "LU2020101",
                "LU1030101", "LU1030201", "LU1030301", "LU1030410",
            ],
            "RepType": ["Injectables", "Injectables", "Injectables", "PDS", "PDS", "PDS", "PDS"],
            "Credit_Date": [date(2026, 10, 15)] * 7,
            "Net_Value": [
                40430193.10, 42030157.05, 31967732.27,
                2779413.34, 2570239.49, 2711581.93, 5406959.91,
            ],
            "DataPeriod": ["2026S2"] * 7,
        }
    )
    state.register("ValidSalesAdjustedHybridsSeparate", sales)

    goals = pl.DataFrame(
        {
            "DataPeriod": ["2026S2"] * 7,
            "Month": [date(2026, 10, 1)] * 7,
            "TerritoryID": [
                "LU1010101", "LU2010101", "LU2020101",
                "LU1030101", "LU1030201", "LU1030301", "LU1030410",
            ],
            "RepType": ["Injectables", "Injectables", "Injectables", "PDS", "PDS", "PDS", "PDS"],
            "Goal": [
                36070359.85, 38653766.28, 28688140.11,
                2993055.90, 2342109.56, 2515954.46, 5177589.45,
            ],
        }
    )
    state.register("ValidGoalsAdjustedMonthBrand", goals)

    state.register("ValidNewHire", pl.DataFrame(schema={"EE ID": pl.String, "HireDate": pl.Date}))
    state.register(
        "ValidLoa",
        pl.DataFrame(
            schema={
                "EE ID": pl.String,
                "LOA Start": pl.Date,
                "FYLOADays": pl.Int64,
                "DataPeriod": pl.String,
            }
        ),
    )

    # Include Nicole Ketaily's 2026-10-03 transfer to prove PCLUB_TRANSFER_EXCLUSIONS keeps her eligible!
    state.register(
        "ValidTransfer",
        pl.DataFrame(
            {
                "EE ID": ["802985"],
                "NewTerritoryID": ["LU1030600"],
                "Transfer Date": [date(2026, 10, 3)],
                "DataPeriod": ["2026S2"],
            }
        ),
    )

    state.register(
        "HybridTerritories",
        pl.DataFrame(schema={"TerritoryID": pl.String, "RepTypeInj": pl.String, "DataPeriod": pl.String}),
    )
    state.register(
        "RDtoAD",
        pl.DataFrame(
            {
                "AreaID": ["LU1010000", "LU2010000", "LU2020000", "LU1030000", "LU1030000", "LU1030000", "LU1030000"],
                "RegionID": ["LU1010100", "LU2010100", "LU2020100", "LU1030100", "LU1030200", "LU1030300", "LU1030400"],
                "DataPeriod": ["2026S2"] * 7,
            }
        ),
    )
    state.register("Terminations", pl.DataFrame(schema={"EmpID": pl.String, "Term Date": pl.Date}))

    state.register(
        "CAPITAL_PClubGoals",
        pl.DataFrame(
            {
                "FiscalYear": [2027, 2027, 2027, 2027, 2027, 2027, 2027, 2027],
                "DataPeriod": ["2026S2", "2026S2", "2026S2", "2026S2", "2027S1", "2027S1", "2027S1", "2027S1"],
                "FiscalQuarter": [1, 2, 1, 2, 3, 4, 3, 4],
                "RegionID": ["LU1030500", "LU1030500", "LU1030600", "LU1030600", "LU1030500", "LU1030500", "LU1030600", "LU1030600"],
                "Goal": [2750000.0, 3937500.0, 0.0, 3937500.0, 2187500.0, 4375000.0, 2187500.0, 4375000.0],
            }
        ),
    )
    state.register(
        "PresidentsClubRankingGroupMap",
        pl.DataFrame(
            {
                "DataPeriod": ["2026S2"] * 8,
                "RepType": ["Injectables", "PDS", "Injectables", "PDS", "Capital", "Injectables", "PDS", "CA"],
                "Hierarchy": [6, 6, 5, 5, 5, 4, 4, 4],
                "RankingGroup": ["ITM-TM", "PDM-TM", "ITM-RD", "PDM-CAP-RD", "PDM-CAP-RD", "MERZ-AD", "MERZ-AD", "MERZ-AD"],
            }
        ),
    )

    if capital_sales is not None:
        state.register("CAPITAL_Sales", capital_sales)
    if manual_perf is not None:
        state.register("PresidentsClubManualPerformance", manual_perf)

    return state


def test_prepare_capital_sales_from_real_october_workbook() -> pl.DataFrame:
    raw_df = pl.read_excel(CAPITAL_OCT_XLSX, sheet_name="DataFY2027")
    prepared = prepare_capital_sales_for_db(raw_df, date(2026, 10, 1))

    assert prepared.columns == list(CAPITAL_SALES_COLUMNS), f"Column mismatch: {prepared.columns}"
    assert prepared.height == 63, f"Expected 63 non-empty DataFY2027 rows, got {prepared.height}"
    assert prepared.schema["TD Revenue"] == pl.Float64
    assert prepared["TD Revenue"].null_count() == 0 or prepared["TD Revenue"].min() >= 0.0

    # Verify <= 2026-10 Merz Revenue sums match Cecilia's workbook to the penny
    oct_sums = (
        prepared.filter(pl.col("Emp ID").is_not_null() & (pl.col("Year-Mo") <= "2026-10"))
        .group_by("Region")
        .agg(pl.col("Merz Revenue").sum().round(2))
        .to_dict(as_series=False)
    )
    by_reg = dict(zip(oct_sums["Region"], oct_sums["Merz Revenue"]))
    assert abs(by_reg["LU1030500"] - 3204781.86) < 0.01
    assert abs(by_reg["LU1030600"] - 836597.05) < 0.01
    print("PASS: test_prepare_capital_sales_from_real_october_workbook (63 rows, 40 cols, exact sums)")
    return prepared


def test_pre_november_baseline() -> None:
    state = _build_synthetic_state(date(2026, 10, 31))
    df = calculate_presidents_club(state)  # Natural toggles OFF for 2026-10-31

    assert df.columns == EXPECTED_PCLUB_COLUMNS
    assert df.filter(pl.col("RepType").is_in(["Capital", "CA"])).height == 0
    assert sorted(df.filter(pl.col("Hierarchy").is_in([4, 5]))["RankingGroup"].unique().to_list()) == [
        "ITM-AD", "ITM-RD", "PDM-AD", "PDM-RD"
    ]
    carla = df.filter((pl.col("TerritoryID") == "LU1030000") & (pl.col("Hierarchy") == 4)).row(0, named=True)
    assert abs(carla["Volume"] - 13468194.67) < 0.01
    assert abs(carla["Goal"] - 13028709.37) < 0.01
    print("PASS: test_pre_november_baseline")


def test_full_combined_october_and_format(oct_cap_sales: pl.DataFrame) -> None:
    tom_manual = pl.DataFrame(
        {
            "PayoutMonth": [date(2026, 10, 1)],
            "TerritoryID": ["LU3000000"],
            "EE ID": ["801087"],
            "RepType": ["CA"],
            "Hierarchy": [4],
            "Volume": [17635206.01],
            "Goal": [20820786.32],
            "Notes": ["Oct FY27 YTD from 11.17 xlsx"],
        }
    )
    state = _build_synthetic_state(
        date(2026, 10, 31), capital_sales=oct_cap_sales, manual_perf=tom_manual
    )
    df = calculate_presidents_club(state, combine_capital=True, combine_ad=True)

    assert df.columns == EXPECTED_PCLUB_COLUMNS

    # Verify PDM-CAP-RD (6 eligible RDs, Nicole 802985 eligible via override, 1 qualifier, 2026-11 excluded)
    rds = df.filter(pl.col("RankingGroup") == "PDM-CAP-RD").sort("Rank")
    assert rds.height == 6
    assert rds["Eligibility"].to_list() == [1] * 6
    assert rds["Qualify"].sum() == 1
    rd_map = {r["TerritoryID"]: r for r in rds.iter_rows(named=True)}
    assert abs(rd_map["LU1030500"]["Volume"] - 3204781.86) < 0.01
    assert abs(rd_map["LU1030500"]["Goal"] - 6687500.00) < 0.01
    assert rd_map["LU1030500"]["Rank"] == 5 and rd_map["LU1030500"]["Score"] == 4.4
    assert abs(rd_map["LU1030600"]["Volume"] - 836597.05) < 0.01
    assert abs(rd_map["LU1030600"]["Goal"] - 3937500.00) < 0.01
    assert rd_map["LU1030600"]["Rank"] == 6 and rd_map["LU1030600"]["Score"] == 6.0

    # Verify MERZ-AD (5 eligible ADs, 1 qualifier, Carla PDM+Cap, Tom CA)
    ads = df.filter(pl.col("RankingGroup") == "MERZ-AD").sort("Rank")
    assert ads.height == 5
    assert ads["Eligibility"].to_list() == [1] * 5
    assert ads["Qualify"].sum() == 1
    ad_map = {r["TerritoryID"]: r for r in ads.iter_rows(named=True)}
    assert ad_map["LU1010000"]["Rank"] == 1 and ad_map["LU1010000"]["Qualify"] == 1
    assert ad_map["LU2020000"]["Rank"] == 2
    assert ad_map["LU2010000"]["Rank"] == 3
    assert ad_map["LU3000000"]["Rank"] == 4 and ad_map["LU3000000"]["Attainment"] == 0.847
    assert ad_map["LU1030000"]["Rank"] == 5 and abs(ad_map["LU1030000"]["Volume"] - 17509573.58) < 0.02
    assert abs(ad_map["LU1030000"]["Goal"] - 23653709.37) < 0.02

    # Verify shared territory LU1030410 deduplicated: both Kathy and Heather get identical rank
    shared = df.filter(pl.col("TerritoryID") == "LU1030410")
    assert shared.height == 2 and shared["Rank"].n_unique() == 1

    # Verify format_presidents_club enriches Capital RDs & Tom + includes Ranking Group
    fmt = format_presidents_club(state)
    assert "Ranking Group" in fmt.columns
    fmt_map = {r["Territory ID"]: r for r in fmt.iter_rows(named=True)}
    assert fmt_map["LU1030500"]["Employee"] == "Tisha Gibson"
    assert fmt_map["LU1030500"]["Territory Name"] == "EAST Capital RD"
    assert fmt_map["LU1030500"]["Ranking Group"] == "PDM-CAP-RD"
    assert fmt_map["LU1030600"]["Employee"] == "Nicole Ketaily"
    assert fmt_map["LU3000000"]["Employee"] == "Tom Maxwell"
    assert fmt_map["LU3000000"]["Territory Name"] == "CORPORATE ACCOUNTS"
    assert fmt_map["LU3000000"]["Ranking Group"] == "MERZ-AD"
    print("PASS: test_full_combined_october_and_format")


def test_lagged_and_partial_lag_masking(oct_cap_sales: pl.DataFrame) -> None:
    # 1. Both Capital & Tom missing (stale prior-month 2026-09-01 present -> NO carry-forward)
    stale_cap = oct_cap_sales.head(1).with_columns(pl.lit(date(2026, 9, 1)).alias("PayoutMonth"))
    stale_tom = pl.DataFrame(
        {
            "PayoutMonth": [date(2026, 9, 1)],
            "TerritoryID": ["LU3000000"],
            "EE ID": ["801087"],
            "RepType": ["CA"],
            "Hierarchy": [4],
            "Volume": [999999.0],
            "Goal": [999999.0],
            "Notes": ["Stale"],
        }
    )
    state_lag = _build_synthetic_state(
        date(2026, 10, 31), capital_sales=stale_cap, manual_perf=stale_tom
    )
    df_lag = calculate_presidents_club(state_lag, combine_capital=True, combine_ad=True)

    for grp, exp_n in (("PDM-CAP-RD", 6), ("MERZ-AD", 5)):
        sub = df_lag.filter(pl.col("RankingGroup") == grp)
        assert sub.height == exp_n
        assert sub["Rank"].null_count() == exp_n
        assert sub["Score"].null_count() == exp_n
        assert sub["Qualify"].sum() == 0

    carla_lag = df_lag.filter((pl.col("TerritoryID") == "LU1030000") & (pl.col("Hierarchy") == 4)).row(0, named=True)
    assert carla_lag["Volume"] is None and carla_lag["Attainment"] is None
    assert abs(carla_lag["Goal"] - 23653709.37) < 0.02

    tom_lag = df_lag.filter(pl.col("TerritoryID") == "LU3000000").row(0, named=True)
    assert tom_lag["Volume"] is None and tom_lag["Goal"] is None and tom_lag["Attainment"] is None

    # Unaffected cohorts remain ranked
    assert df_lag.filter(pl.col("RankingGroup") == "ITM-RD")["Rank"].null_count() == 0

    # 2. Partial lag: Capital present, Tom missing -> PDM-CAP-RD ranked, MERZ-AD masked
    state_partial = _build_synthetic_state(
        date(2026, 10, 31), capital_sales=oct_cap_sales, manual_perf=stale_tom
    )
    df_partial = calculate_presidents_club(state_partial, combine_capital=True, combine_ad=True)
    assert df_partial.filter(pl.col("RankingGroup") == "PDM-CAP-RD")["Rank"].null_count() == 0
    assert df_partial.filter(pl.col("RankingGroup") == "PDM-CAP-RD")["Qualify"].sum() == 1
    assert df_partial.filter(pl.col("RankingGroup") == "MERZ-AD")["Rank"].null_count() == 5
    assert df_partial.filter(pl.col("RankingGroup") == "MERZ-AD")["Qualify"].sum() == 0
    print("PASS: test_lagged_and_partial_lag_masking")


def test_multi_loa_and_91_day_boundary() -> None:
    """Cumulative FY LOA >= 91 days disqualifies; 90 days stays eligible; negative clamped; S2->S1 carries over."""
    # Case 1: 2026S2 multiple spells summing to 91 vs 90 + negative future-FY row
    nh_df = pl.DataFrame(
        {
            "EE ID": ["100001", "100002", "100003"],
            "HireDate": [date(2020, 1, 1)] * 3,
        }
    )
    state_s2 = _build_synthetic_state(date(2026, 10, 31))
    state_s2.register("ValidNewHire", nh_df)
    state_s2.register(
        "ValidLoa",
        pl.DataFrame(
            {
                "EE ID": [
                    "100001", "100001",  # 45 + 46 = 91 -> disqualified
                    "100002", "100002",  # 45 + 45 = 90 -> eligible
                    "100003", "100003",  # -30 clamped to 0 + 91 = 91 -> disqualified
                ],
                "LOA Start": [
                    date(2026, 7, 1), date(2026, 9, 1),
                    date(2026, 7, 1), date(2026, 9, 1),
                    date(2026, 6, 1), date(2026, 7, 15),
                ],
                "FYLOADays": [45, 46, 45, 45, -30, 91],
                "DataPeriod": ["2026S2"] * 6,
            }
        ),
    )
    df_s2 = calculate_presidents_club(state_s2)
    elig_map = dict(zip(df_s2["EE ID"].to_list(), df_s2["Eligibility"].to_list()))
    assert elig_map["100001"] == 0, f"Expected 91-day multi-LOA ineligible, got {elig_map['100001']}"
    assert elig_map["100002"] == 1, f"Expected 90-day multi-LOA eligible, got {elig_map['100002']}"
    assert elig_map["100003"] == 0, f"Expected clamped -30 + 91 = 91 ineligible, got {elig_map['100003']}"

    # Case 2: 2027S1 carries prior-semester 2026S2 LOA via HistoricalLoa and deduplicates by (EE ID, LOA Start)
    state_s1 = _build_synthetic_state(date(2027, 3, 31))
    state_s1.register("ValidNewHire", nh_df)
    state_s1.register(
        "ValidGoalsAdjustedMonthBrand",
        state_s1.get("ValidGoalsAdjustedMonthBrand").with_columns(
            pl.lit("2027S1").alias("DataPeriod"),
            pl.lit(date(2027, 3, 1)).alias("Month"),
        ),
    )
    state_s1.register(
        "ValidSalesAdjustedHybridsSeparate",
        state_s1.get("ValidSalesAdjustedHybridsSeparate").with_columns(
            pl.lit(date(2027, 3, 15)).alias("Credit_Date")
        ),
    )
    state_s1.register(
        "RDtoAD",
        state_s1.source("RDtoAD").with_columns(pl.lit("2027S1").alias("DataPeriod")),
    )
    state_s1.register(
        "ValidLoa",
        pl.DataFrame(
            {
                "EE ID": ["100001", "100002"],
                "LOA Start": [date(2027, 1, 10), date(2026, 12, 1)],  # 100002 same spell as S2
                "FYLOADays": [41, 60],
                "DataPeriod": ["2027S1", "2027S1"],
            }
        ),
    )
    state_s1.register(
        "HistoricalLoa",
        pl.DataFrame(
            {
                "EE ID": ["100001", "100002"],
                "LOA Start": [date(2026, 8, 1), date(2026, 12, 1)],
                "FYLOADays": [50, 50],  # 100001: 50+41=91 -> 0; 100002 deduped to 60 -> 1
                "DataPeriod": ["2026S2", "2026S2"],
            }
        ),
    )
    df_s1 = calculate_presidents_club(state_s1)
    elig_s1 = dict(zip(df_s1["EE ID"].to_list(), df_s1["Eligibility"].to_list()))
    assert elig_s1["100001"] == 0, f"Expected S2(50)+S1(41)=91 ineligible, got {elig_s1['100001']}"
    assert elig_s1["100002"] == 1, f"Expected deduped cross-semester spell (60) eligible, got {elig_s1['100002']}"
    print("PASS: test_multi_loa_and_91_day_boundary")


if __name__ == "__main__":
    oct_cap = test_prepare_capital_sales_from_real_october_workbook()
    test_pre_november_baseline()
    test_full_combined_october_and_format(oct_cap)
    test_lagged_and_partial_lag_masking(oct_cap)
    test_multi_loa_and_91_day_boundary()
    print("\nALL PHASE 3 PRESIDENTS CLUB UNIT TESTS PASSED.")
