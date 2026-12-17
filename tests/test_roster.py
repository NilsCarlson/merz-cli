"""Synthetic unit tests for Roster overrides (ROSTER_CALCULATION_SPEC.md)."""

from __future__ import annotations

from datetime import date

import duckdb
import polars as pl

from merz_cli.config import Config, Hierarchy, ItmPdmConfig, SalesForce, SftpConfig
from merz_cli.engine.itm_pdm.roster import processed_roster
from merz_cli.engine.itm_pdm.state import PipelineState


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
        sales_forces=[
            SalesForce(name="PDM", official_name="Portfolio Development Manager", value="PDS"),
            SalesForce(name="ITM", official_name="Injectables Territory Manager", value="Injectables"),
        ],
        itm_pdm=ItmPdmConfig(),
    )


def _run_roster(rows: list[dict], roster_date: date = date(2026, 11, 30)) -> pl.DataFrame:
    db = duckdb.connect(":memory:")
    try:
        state = PipelineState(
            db=db,
            config=_make_config(),
            sales_date=roster_date,
            roster_date=roster_date,
            adjustments_date=roster_date,
            sales_through=roster_date,
        )
        state.register("SalesRoster", pl.DataFrame(rows))
        state.register(
            "Terminations",
            pl.DataFrame(schema={"EmpID": pl.String, "Term Date": pl.Date, "DataPeriod": pl.String}),
        )
        _, _, _, _, report = processed_roster(state)
        return report
    finally:
        db.close()


def _base_row(
    terr_id: str,
    terr_name: str,
    tbm: str | None,
    tbm_id: str | None,
    hire: str | None,
    bu: str = "Injectables",
    roster_date: date = date(2026, 11, 30),
) -> dict:
    return {
        "DataDate": roster_date,
        "TerritoryID": terr_id,
        "TerritoryName": terr_name,
        "TBM": tbm,
        "TBMID": tbm_id,
        "TBMDateHired": hire,
        "BusinessUnit": bu,
        "RegionID": "LU1020100",
        "RegionName": "Carolina",
        "RBM": "RD Name",
        "RBMID": "900001",
        "Division": "LU1020000",
        "DivisionName": "South",
        "DBM": "AD Name",
        "DBMID": "900002",
        "ABM": "Christopher VanDyk",
        "ABMID": "803406",
    }


def test_rola_hameid_moved_to_vacant_columbia() -> None:
    report = _run_roster(
        [
            _base_row("LU1020106", "Winston Salem", "Rola Hameid", "803600", "2026-11-30"),
            _base_row("LU1020110", "Columbia", None, None, None),
        ]
    )
    terrs = {
        r["TerritoryID"]: r
        for r in report.filter(pl.col("Hierarchy") == 6).to_dicts()
    }
    assert terrs["LU1020110"]["EE ID"] == "803600"
    assert terrs["LU1020110"]["FullName"] == "Rola Hameid"
    assert terrs["LU1020110"]["HireDate"] == date(2026, 11, 30)
    assert terrs["LU1020106"]["EE ID"] == "LU1020106-VACANT"
    assert terrs["LU1020106"]["FullName"] is None


def test_rola_hameid_does_not_overwrite_occupied_columbia() -> None:
    report = _run_roster(
        [
            _base_row("LU1020106", "Winston Salem", "Rola Hameid", "803600", "2026-11-30"),
            _base_row("LU1020110", "Columbia", "Existing Rep", "809999", "2024-01-15"),
        ]
    )
    terrs = {
        r["TerritoryID"]: r
        for r in report.filter(pl.col("Hierarchy") == 6).to_dicts()
    }
    assert terrs["LU1020110"]["EE ID"] == "809999"
    assert terrs["LU1020106"]["EE ID"] == "803600"


if __name__ == "__main__":
    test_rola_hameid_moved_to_vacant_columbia()
    print("  [PASS] test_rola_hameid_moved_to_vacant_columbia")
    test_rola_hameid_does_not_overwrite_occupied_columbia()
    print("  [PASS] test_rola_hameid_does_not_overwrite_occupied_columbia")
    print("\nALL ROSTER UNIT TESTS PASSED.")
