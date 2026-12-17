"""Synthetic unit tests for Curve Payout & Eligible Curve Payout (CURVE_PAYOUT_CALCULATION_SPEC.md)."""

from __future__ import annotations

from datetime import date

import duckdb
import polars as pl

from merz_cli.config import Config, Hierarchy, ItmPdmConfig, SftpConfig
from merz_cli.engine.itm_pdm.curve_payout import calculate_curve_payout
from merz_cli.engine.itm_pdm.eligibility_payout import calculate_eligibility_curve_payout
from merz_cli.engine.itm_pdm.state import PipelineState


def _make_config(
    *,
    cap_loa_bonus_at_target: bool = False,
    allow_sub90_loa_inclusion: bool = False,
) -> Config:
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
        itm_pdm=ItmPdmConfig(
            cap_loa_bonus_at_target=cap_loa_bonus_at_target,
            allow_sub90_loa_inclusion=allow_sub90_loa_inclusion,
        ),
    )


def _pay_curve() -> pl.DataFrame:
    # Simple linear pay curve: 0.70 -> 0.30, 0.80 -> 0.60, 0.90 -> 0.80, 1.00 -> 1.00, 1.10 -> 1.30
    atts = [round(i / 100.0, 2) for i in range(0, 121)]
    pays = []
    for a in atts:
        if a < 0.70:
            pays.append(0.0)
        elif a < 0.80:
            pays.append(round(0.30 + (a - 0.70) * 3.0, 4))
        elif a < 1.00:
            pays.append(round(0.60 + (a - 0.80) * 2.0, 4))
        else:
            pays.append(round(1.00 + (a - 1.00) * 3.0, 4))
    return pl.DataFrame({"DataPeriod": ["2026S2"] * len(atts), "Attainment": atts, "Payout": pays})


def test_zero_sales_territory_and_shared_territory_rollup() -> None:
    """Zero-sales territories are included; LU1030410 counts 2x in Region AVG and 1x in Sales/Goal."""
    db = duckdb.connect(":memory:")
    try:
        state = PipelineState(
            db=db,
            config=_make_config(),
            sales_date=date(2026, 10, 31),
            roster_date=date(2026, 10, 31),
            adjustments_date=date(2026, 10, 31),
            sales_through=date(2026, 10, 31),
        )
        state.register("PayCurve", _pay_curve())
        state.register(
            "TargetPay",
            pl.DataFrame({"DataPeriod": ["2026S2"], "Level": [1], "RepType": ["PDS"], "TargetPay": [37500.0]}),
        )
        state.register(
            "MultiplierDenominator",
            pl.DataFrame(
                {
                    "DataPeriod": ["2026S2", "2026S2"],
                    "RepType": ["PDS", "PDS-All"],
                    "Denominator": [5_000_000.0, 5_000_000.0],
                }
            ),
        )
        state.register(
            "RDtoAD",
            pl.DataFrame({"DataPeriod": ["2026S2"], "AreaID": ["LU1030000"], "RegionID": ["LU1030400"]}),
        )
        state.register(
            "ValidGoalsAdjusted",
            pl.DataFrame(
                {
                    "DataPeriod": ["2026S2", "2026S2"],
                    "TerritoryID": ["LU1030410", "LU1030401"],
                    "RepType": ["PDS", "PDS"],
                    "GoalAdj": [4_000_000.0, 2_000_000.0],
                }
            ),
        )
        # Only LU1030410 has sales; LU1030401 has zero sales
        state.register(
            "ValidSalesAdjusted",
            pl.DataFrame(
                {
                    "TerritoryID": ["LU1030410"],
                    "RepType": ["PDS"],
                    "Credit_Date": [date(2026, 10, 15)],
                    "Net_Value": [4_000_000.0],
                }
            ),
        )
        state.register(
            "ValidReportRoster",
            pl.DataFrame(
                {
                    "DataDate": [date(2026, 10, 31)] * 5,
                    "TerritoryID": ["LU1030410", "LU1030410", "LU1030401", "LU1030400", "LU1030000"],
                    "TerritoryName": ["Whittier", "Whittier", "ZeroTerr", "Reg4", "Area3"],
                    "FullName": ["Rep A", "Rep B", "Rep C", "RD", "AD"],
                    "EE ID": ["802333", "802734", "1003", "2001", "3001"],
                    "HireDate": [date(2020, 1, 1)] * 5,
                    "RepType": ["PDS"] * 5,
                    "Hierarchy": [6, 6, 6, 5, 4],
                }
            ),
        )
        curve = calculate_curve_payout(state)
        by_terr = {
            (r["TerritoryID"], r["EE ID"]): r for r in curve.to_dicts()
        }
        # Zero-sales territory is present with Payout = 0.0
        assert by_terr[("LU1030401", "1003")]["Payout"] == 0.0
        # Region LU1030400 has 3 TM rows: 37500, 37500, 0 -> avg = 25000 * 1.42 = 35500.0
        reg = by_terr[("LU1030400", "2001")]
        assert reg["Sales"] == 4_000_000.0  # LU1030410 NOT double-counted
        assert reg["Goal"] == 6_000_000.0
        assert reg["Payout"] == 35500.0
        # Area LU1030000 divides by fixed 5.0 -> 35500.0 / 5.0 = 7100.0
        assert by_terr[("LU1030000", "3001")]["Payout"] == 7100.0
    finally:
        db.close()


def test_optimal_prefix_loa_inclusion_and_any_month_m34_floor() -> None:
    """Individual optimal prefix inclusion picks best LOA subset; M3-M4 floor applies in M4 (any month) for TMs only; RD LOA does not leak to AD."""
    db = duckdb.connect(":memory:")
    try:
        state = PipelineState(
            db=db,
            config=_make_config(),
            sales_date=date(2026, 10, 31),
            roster_date=date(2026, 10, 31),  # Month 4 (not Month 6!)
            adjustments_date=date(2026, 10, 31),
            sales_through=date(2026, 10, 31),
        )
        state.register("PayCurve", _pay_curve())
        state.register(
            "RDtoAD",
            pl.DataFrame({"DataPeriod": ["2026S2"], "AreaID": ["LU1010000"], "RegionID": ["LU1010100"]}),
        )
        state.register(
            "Terminations",
            pl.DataFrame(schema={"EmpID": pl.String, "Term Date": pl.Date, "DataPeriod": pl.String}),
        )
        state.register(
            "ValidTransfer",
            pl.DataFrame(
                schema={
                    "EE ID": pl.String,
                    "PeriodTransferDate": pl.Date,
                    "OldTerritoryID": pl.String,
                    "NewTerritoryID": pl.String,
                }
            ),
        )
        # Non-LOA base: 1 terr at $20,000.
        # LOA Terr A (>=90%): $35,000 + $3,750 = $38,750 (raises avg to $29,375).
        # LOA Terr B (>=90%): $22,000 + $3,750 = $25,750 (< $29,375 -> excluded by prefix opt!).
        # LOA Terr C (<90%): $10,000 (excluded).
        # Non-LOA M3 new hire Terr D: $0 payout, TargetPay $37,500 -> 80% floor = 0.60 * 37500 = $22,500 * elig.
        # Actually put Terr D in same region with $20,000 so base avg = $20,000, or $0 -> let's give Terr D $20,000?
        # No, test M3-M4 floor on a $0-payout territory in a second region or separately.
        # Here keep Terr D at $0 payout? Let's make base = [T1: $20,000, T4(M3 hire): $20,000] -> BaseAvg = $20,000!
        # Wait: if T4 has LandPayout=$10,000 (< floor $22,500), and T1 has $30,000, BaseAvg = $20,000!
        curve = pl.DataFrame(
            {
                "DataDate": [date(2026, 10, 31)] * 7,
                "RosterDataDate": [date(2026, 10, 31)] * 7,
                "DataPeriod": ["2026S2"] * 7,
                "TerritoryID": [
                    "LU1010101", "LU1010102", "LU1010103", "LU1010104", "LU1010105",
                    "LU1010100", "LU1010000",
                ],
                "EE ID": ["101", "102", "103", "104", "105", "201", "301"],
                "RepType": ["Injectables"] * 7,
                "Hierarchy": [6, 6, 6, 6, 6, 5, 4],
                "Sales": [100.0, 95.0, 90.0, 75.0, 50.0, 410.0, 410.0],
                "Goal": [100.0, 100.0, 100.0, 100.0, 100.0, 500.0, 500.0],
                "Attainment": [1.0, 0.95, 0.90, 0.75, 0.50, 0.82, 0.82],
                "RawPayPercent": [1.0, 0.9, 0.8, 0.45, 0.0, 0.63, 0.63],
                "PayPercent": [1.0, 0.9, 0.8, 0.45, 0.0, 0.63, 0.63],
                "TargetPay": [37500.0] * 5 + [53250.0, 53250.0],
                "MultiplierPayout": [0.0] * 7,
                "Payout": [30000.0, 35000.0, 22000.0, 10000.0, 10000.0, 0.0, 0.0],
            }
        )
        state.register("ValidCurvePayout", curve)
        state.register(
            "ValidReportRoster",
            pl.DataFrame(
                {
                    "DataDate": [date(2026, 10, 31)] * 7,
                    "TerritoryID": curve["TerritoryID"],
                    "TerritoryName": curve["TerritoryID"],
                    "FullName": ["Rep " + x for x in curve["EE ID"].to_list()],
                    "EE ID": curve["EE ID"],
                    "HireDate": [date(2020, 1, 1)] * 4 + [date(2026, 9, 15), date(2020, 1, 1), date(2020, 1, 1)],
                    "RepType": ["Injectables"] * 7,
                    "Hierarchy": curve["Hierarchy"],
                }
            ),
        )
        # 102, 103, 104 are on 40-day LOA; RD 201 is ALSO on 55-day LOA (must NOT affect AD 301!)
        state.register(
            "ValidLoa",
            pl.DataFrame(
                {
                    "EE ID": ["102", "103", "104", "201"],
                    "LOADays": [40, 40, 40, 55],
                    "MoreThan30": [1, 1, 1, 1],
                    "PeriodLOAStart": [date(2026, 8, 1)] * 4,
                    "PeriodLOAEnd": [date(2026, 9, 9), date(2026, 9, 9), date(2026, 9, 9), date(2026, 9, 24)],
                }
            ),
        )
        state.register(
            "ValidNewHire",
            pl.DataFrame(
                {
                    "EE ID": ["101", "102", "103", "104", "105", "201", "301"],
                    "HireMonth": [0, 0, 0, 0, 3, 0, 0],  # 105 is M3 new hire
                }
            ),
        )
        state.register(
            "ValidFullEligibilityTransfersSeparate",
            pl.DataFrame(
                {
                    "DataPeriod": ["2026S2"] * 7,
                    "DataDate": [date(2026, 10, 31)] * 7,
                    "TerritoryID": curve["TerritoryID"],
                    "TerritoryName": curve["TerritoryID"],
                    "FullName": ["Rep " + x for x in curve["EE ID"].to_list()],
                    "EE ID": curve["EE ID"],
                    "HireDate": [date(2020, 1, 1)] * 7,
                    "RepType": ["Injectables"] * 7,
                    "Hierarchy": curve["Hierarchy"],
                    "Eligibility": [1.0, 0.78, 0.78, 0.78, 0.5, 0.7, 1.0],
                }
            ),
        )
        sep, emp = calculate_eligibility_curve_payout(state)
        sep_map = {r["EE ID"]: r for r in sep.to_dicts()}

        # Prefix 0 (non-LOA 101 + 105): (30000 + 10000)/2 = 20000
        # Prefix 1 (+102 @ 38750): (40000 + 38750)/3 = 26250.0
        # Prefix 2 (+103 @ 25750): (40000 + 38750 + 25750)/4 = 26125.0 (< 26250.0!)
        # Optimal avg = 26250.0 -> Region LandPayout = 26250 * 1.42 = 37275.0
        assert sep_map["201"]["LandPayout"] == 37275.0
        assert round(sep_map["201"]["Payout"], 2) == round(37275.0 * 0.7, 2)
        # AD 301 gets full 37275.0 (RD's 55-day LOA does NOT leak upward)
        assert sep_map["301"]["LandPayout"] == 37275.0
        assert sep_map["301"]["Payout"] == 37275.0
        # M3 new hire 105 gets 80% floor (0.60 * 37500 * 0.5 = 11250.0 > 10000 * 0.5 = 5000.0) in M4!
        assert sep_map["105"]["Payout"] == 11250.0
    finally:
        db.close()


if __name__ == "__main__":
    test_zero_sales_territory_and_shared_territory_rollup()
    print("  [PASS] test_zero_sales_territory_and_shared_territory_rollup")
    test_optimal_prefix_loa_inclusion_and_any_month_m34_floor()
    print("  [PASS] test_optimal_prefix_loa_inclusion_and_any_month_m34_floor")
    print("\nALL CURVE PAYOUT UNIT TESTS PASSED.")
