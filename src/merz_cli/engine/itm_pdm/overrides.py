"""Isolated 2026S2+ employee, territory, and period-specific overrides.

Keeping business exceptions here prevents core calculation modules from
accumulating inline hardcoded employee IDs and date checks.
"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from .state import PipelineState


# ---------------------------------------------------------------------------
# Roster constants & overrides
# ---------------------------------------------------------------------------
NEIL_TOMPKIN_AREA_TERRITORY = "LU1010001"
HEATHER_BANES_ID = "802734"
HEATHER_BANES_TERRITORY = "LU1030410"
HEATHER_BANES_HIRE_DATE = "2022-03-21"
LAGUNA_BEACH_TERRITORY = "LU2020108"
LAGUNA_BEACH_COLLAPSE_DATE = date(2026, 8, 31)
OCT_SALES_ADJ_CUTOFF_DATE = date(2026, 12, 2)
TARYN_BLAIR_ID = "803477"
CHRIS_VANDYK_ID = "803406"
ROLA_HAMEID_ID = "803600"
COLUMBIA_TERRITORY_ID = "LU1020110"

# ---------------------------------------------------------------------------
# Active 2026S2 employee exception constants (used in Phase 2 & 3)
# ---------------------------------------------------------------------------
JOY_MCARTHUR_ID = "801169"
BRANDON_BIXLER_ID = "803412"
JENNIFER_BAILLY_ID = "801784"
ALEX_SHAYLER_ID = "802131"
KATHY_HABERT_ID = "802333"
MADISON_WOJTKOWIAK_ID = "803350"
PEYTON_LECOMPTE_ID = "803550"
ABIGAIL_LAMB_ID = "803542"
LARRY_WOODWARD_ID = "802476"
NICOLE_KETAILY_ID = "802985"

# President's Club eligibility exclusions (strictly scoped to presidents_club.py)
PCLUB_LOA_EXCLUSIONS: tuple[str, ...] = (
    "802950",  # Jennifer Gallagher LOA exception
)
PCLUB_TRANSFER_EXCLUSIONS: tuple[str, ...] = (
    "910048",  # Linda Matthews transfer exception
    "803036",  # Anna Zealy transfer accounted for in RepAlignment
    "802869",  # Emily Tomae exception
    NICOLE_KETAILY_ID,  # Nicole Ketaily Capital RD PCLUB eligibility override
)

FIRST_WORKDAY_HIRE_OVERRIDES: dict[str, tuple[date, date]] = {
    # EE ID -> (actual hire date, effective start date for draw/catchup credit)
    PEYTON_LECOMPTE_ID: (date(2026, 8, 3), date(2026, 7, 31)),
    ABIGAIL_LAMB_ID: (date(2026, 7, 7), date(2026, 6, 30)),
}


def apply_roster_overrides(
    roster: pl.DataFrame,
    roster_date: date,
) -> pl.DataFrame:
    """Apply active 2026S2+ roster adjustments before splitting hierarchies."""
    # Exclude Neil Tompkin's non-IC Area Territory
    roster = roster.filter(pl.col("TerritoryID") != NEIL_TOMPKIN_AREA_TERRITORY)

    # Mirror Heather Banes on shared territory LU1030410 if missing from roster
    if roster.filter(pl.col("TBMID") == HEATHER_BANES_ID).height == 0:
        mirror_rows = roster.filter(pl.col("TerritoryID") == HEATHER_BANES_TERRITORY)
        if mirror_rows.height > 0:
            heather_row = mirror_rows.head(1).with_columns(
                pl.lit("Heather Banes").alias("TBM"),
                pl.lit(HEATHER_BANES_ID).alias("TBMID"),
                pl.lit(HEATHER_BANES_HIRE_DATE).alias("TBMDateHired"),
            )
            roster = roster.vstack(heather_row)

    # Remove Laguna Beach territory starting August 31, 2026
    if roster_date >= LAGUNA_BEACH_COLLAPSE_DATE:
        roster = roster.filter(pl.col("TerritoryID") != LAGUNA_BEACH_TERRITORY)

    # Move Rola Hameid (803600) from Winston Salem to Columbia (LU1020110) if Columbia is vacant
    rola_rows = roster.filter(pl.col("TBMID").cast(pl.String) == ROLA_HAMEID_ID)
    if rola_rows.height > 0:
        rola_terr = str(rola_rows["TerritoryID"][0])
        rola_hire = rola_rows["TBMDateHired"][0]
        columbia_rows = roster.filter(pl.col("TerritoryID") == COLUMBIA_TERRITORY_ID)
        columbia_emp = columbia_rows["TBMID"][0] if columbia_rows.height > 0 else None
        columbia_vacant = columbia_emp is None or "VACANT" in str(columbia_emp).upper()
        if rola_terr != COLUMBIA_TERRITORY_ID and columbia_vacant:
            roster = roster.with_columns(
                pl.when(pl.col("TerritoryID") == COLUMBIA_TERRITORY_ID)
                .then(pl.lit("Rola Hameid"))
                .when(pl.col("TerritoryID") == rola_terr)
                .then(pl.lit(None))
                .otherwise(pl.col("TBM"))
                .alias("TBM"),
                pl.when(pl.col("TerritoryID") == COLUMBIA_TERRITORY_ID)
                .then(pl.lit(ROLA_HAMEID_ID))
                .when(pl.col("TerritoryID") == rola_terr)
                .then(pl.lit(None))
                .otherwise(pl.col("TBMID"))
                .alias("TBMID"),
                pl.when(pl.col("TerritoryID") == COLUMBIA_TERRITORY_ID)
                .then(pl.lit(rola_hire))
                .when(pl.col("TerritoryID") == rola_terr)
                .then(pl.lit(None))
                .otherwise(pl.col("TBMDateHired"))
                .alias("TBMDateHired"),
            )

    return roster


def apply_territory_id_overrides(territories: pl.DataFrame) -> pl.DataFrame:
    """Backfill missing employee IDs on territory roster rows."""
    return territories.with_columns(
        pl.when(pl.col("TBM").str.contains("Taryn") & pl.col("TBM").str.contains("Blair"))
        .then(pl.lit(TARYN_BLAIR_ID))
        .otherwise(pl.col("TBMID"))
        .alias("TBMID")
    )


def filter_roster_terminations(
    terminations: pl.DataFrame,
    state: PipelineState,
) -> pl.DataFrame:
    """Filter Terminations to those effective on or before roster_date.

    Reps terminated after roster_date remain on the roster with their name/EE ID
    (and have their pay zeroed out in eligibility_payout unless overridden).
    """
    terms = terminations.with_columns(pl.col("EmpID").cast(str))
    if "DataPeriod" in terms.columns:
        terms = terms.filter(pl.col("DataPeriod") == state.data_period)
    if "Term Date" in terms.columns:
        terms = terms.filter(pl.col("Term Date") <= state.roster_date)

    return terms


def filter_payout_terminations(
    terminations: pl.DataFrame,
    state: PipelineState,
) -> pl.DataFrame:
    """Filter Terminations for payout zeroing, applying active 2026S2+ exceptions."""
    terms = terminations.with_columns(pl.col("EmpID").cast(str))
    if "DataPeriod" in terms.columns:
        terms = terms.filter(pl.col("DataPeriod") == state.data_period)

    # Larry Woodward termed 2026-11-17 (late); keep paid for October 2026 payout
    if state.data_period == "2026S2" and state.roster_date == date(2026, 10, 31):
        terms = terms.filter(pl.col("EmpID") != LARRY_WOODWARD_ID)

    return terms


def is_first_workday_hire_draw_eligible() -> pl.Expr:
    """Condition for new hires whose first workday grants full draw eligibility that month."""
    cond = pl.lit(False)
    for ee_id, (actual_hire, _effective_start) in FIRST_WORKDAY_HIRE_OVERRIDES.items():
        month_start = date(actual_hire.year, actual_hire.month, 1)
        cond = cond | (
            (pl.col("EE ID") == ee_id)
            & (pl.col("HireDate") == actual_hire)
            & (pl.col("DrawMonth") >= month_start)
        )
    return cond


def is_excluded_catchup_month(data_period: str) -> pl.Expr:
    """Prior draw months excluded from TM catch-up due to upstream LOA overrides.

    Joy McArthur (801169) was on LOA through 2026-08-03 (paid $0 for July),
    but valid_loa_sp.sql overrides her LOA End to 2026-06-30 for 2026S2,
    leaving Eligibility = 1.0 in ValidEligDrawPayout for 2026-07-01.
    """
    if data_period == "2026S2":
        return (pl.col("EE ID") == JOY_MCARTHUR_ID) & (
            pl.col("DrawMonth") == date(2026, 7, 1)
        )
    return pl.lit(False)


def apply_pclub_alignment_overrides(
    rep_alignment: pl.DataFrame,
    data_period: str,
) -> pl.DataFrame:
    """Apply 2026S2+ President's Club effective start date overrides."""
    if data_period == "2026S2":
        # Abigail Lamb receives July credit from July 1
        rep_alignment = rep_alignment.with_columns(
            pl.when(pl.col("EE ID") == ABIGAIL_LAMB_ID)
            .then(pl.lit(date(2026, 7, 1)))
            .otherwise(pl.col("StartDate"))
            .alias("StartDate")
        )
    return rep_alignment


def filter_goal_adjustments_for_period(
    goal_adj: pl.DataFrame,
    state: PipelineState,
) -> pl.DataFrame:
    """Exclude November-effective adjustments when running pre-November 2026S2 rosters."""
    if state.data_period == "2026S2" and state.roster_date < date(2026, 11, 1):
        if state.has_source("GoalsAdjustedBrandMonth_October_20261119"):
            oct_excl = state.source("GoalsAdjustedBrandMonth_October_20261119").select(
                "TerritoryID",
                pl.col("BusinessUnit").alias("Business Unit"),
                "Product",
                "Month",
                pl.col("PlanPeriod").alias("DataPeriod"),
            )
            goal_adj = goal_adj.join(
                oct_excl,
                on=["TerritoryID", "Business Unit", "Product", "Month", "DataPeriod"],
                how="anti",
            )

        for table_name in (
            "GoalsAdjustedBrandMonth_PatrickEvans_20261119",
            "GoalsAdjustedBrandMonth_WendyForsti_20261119",
        ):
            if state.has_source(table_name):
                excl = state.source(table_name)
                if excl.schema.get("Month") == pl.String:
                    excl = excl.with_columns(pl.col("Month").str.to_date("%Y-%m-%d"))
                excl = excl.select(
                    "TerritoryID",
                    "Business Unit",
                    "Product",
                    "Month",
                    "DataPeriod",
                )
                goal_adj = goal_adj.join(
                    excl,
                    on=[
                        "TerritoryID",
                        "Business Unit",
                        "Product",
                        "Month",
                        "DataPeriod",
                    ],
                    how="anti",
                )

    return goal_adj


def apply_goal_overrides(
    adjusted: pl.DataFrame,
    state: PipelineState,
) -> pl.DataFrame:
    """Apply date-gated 2026S2 goal adjustment tables."""
    # Laguna Beach collapsed effective 8/31/2026
    if state.roster_date >= LAGUNA_BEACH_COLLAPSE_DATE:
        adjusted = adjusted.filter(pl.col("TerritoryID") != LAGUNA_BEACH_TERRITORY)
        if state.has_source("GoalsAdjustedBrandMonth_LagunaBeachCollapsed"):
            adjusted = adjusted.update(
                other=state.source(
                    "GoalsAdjustedBrandMonth_LagunaBeachCollapsed"
                ).rename({"Goals": "Goal"}),
                left_on=["TerritoryID", "RepType", "Brand", "Month", "DataPeriod"],
                right_on=[
                    "TerritoryID",
                    "Business Unit",
                    "Product",
                    "Month",
                    "DataPeriod",
                ],
                how="left",
            )

    return adjusted


def apply_sales_overrides(
    adjusted: pl.DataFrame,
    state: PipelineState,
) -> pl.DataFrame:
    """Apply period-specific 2026S2 sales adjustment tables without double-counting."""
    if (
        state.data_period == "2026S2"
        and state.sales_through >= date(2026, 10, 1)
        and state.adjustments_date < OCT_SALES_ADJ_CUTOFF_DATE
        and state.has_source("IC_SalesAdjustments_October_2026_11_20")
    ):
        oct_adj = (
            state.source("IC_SalesAdjustments_October_2026_11_20")
            .with_columns(
                pl.col("Year-Mo").str.to_date("%Y-%m").alias("Credit_Date"),
                pl.lit("PDS").alias("RepType"),
                pl.lit(state.sales_date).alias("DataDate"),
                pl.lit(state.adjustments_date).alias("AdjustmentsDataDate"),
                pl.lit(state.data_period).alias("DataPeriod"),
            )
            .rename({"Adjustments": "Net_Value", "Product": "BrandName"})
            .with_columns(
                pl.lit("adjustment-")
                .add(pl.col("TerritoryID"))
                .add("-")
                .add(pl.col("BrandName"))
                .add("-")
                .add(pl.col("Net_Value").cast(str))
                .add("-")
                .add(pl.col("Credit_Date").dt.to_string("%Y-%m-%d"))
                .alias("UniqueKey"),
            )
            .select(
                "UniqueKey",
                "TerritoryID",
                "RepType",
                "Credit_Date",
                "Net_Value",
                "BrandName",
                "DataDate",
                "AdjustmentsDataDate",
                "DataPeriod",
            )
        )

        # Only append rows not already present in IC_SalesAdjustments (Merz added
        # these 4 adjustments to the official SFTP file starting 2026-11-22).
        existing_adj_keys = adjusted.filter(
            pl.col("UniqueKey").str.starts_with("adjustment-")
        ).select("TerritoryID", "RepType", "BrandName", "Credit_Date", "Net_Value")

        oct_adj = oct_adj.join(
            existing_adj_keys,
            on=["TerritoryID", "RepType", "BrandName", "Credit_Date", "Net_Value"],
            how="anti",
        )
        if oct_adj.height > 0:
            adjusted = pl.concat([adjusted, oct_adj], how="diagonal")

    return adjusted


def apply_loa_overrides(
    loas: pl.DataFrame,
    data_period: str,
    plan_period_start: date,
    plan_period_end: date,
) -> pl.DataFrame:
    """Filter and patch active 2026S2+ LOA records."""
    # Ensure TMID is string for consistent matching
    loas = loas.with_columns(pl.col("TMID").cast(str))

    # Filter to LOAs overlapping plan period (plus Joy McArthur exception in 2026S2)
    loas = loas.filter(
        (pl.col("LOA End").fill_null(plan_period_end) >= plan_period_start)
        | (
            (pl.lit(data_period) == "2026S2")
            & (pl.col("TMID") == JOY_MCARTHUR_ID)
            & (pl.col("LOA End") == date(2026, 6, 30))
        )
    )

    if data_period == "2026S2":
        loas = loas.with_columns(
            pl.when(pl.col("TMID") == JOY_MCARTHUR_ID)
            .then(pl.lit(date(2026, 6, 30)))
            .when(pl.col("TMID") == BRANDON_BIXLER_ID)
            .then(pl.lit(date(2026, 10, 19)))
            .otherwise(pl.col("LOA End"))
            .alias("LOA End")
        )

    if data_period in ("2026S2", "2027S1"):
        # Jennifer Bailly: 2026-08-06 to 2026-09-29
        if loas.filter(pl.col("TMID") == JENNIFER_BAILLY_ID).height == 0:
            jb_row = pl.DataFrame(
                {
                    "Territory ID": ["LU2020100"],
                    "TM Name": ["Jennifer Bailly"],
                    "TMID": [JENNIFER_BAILLY_ID],
                    "LOA Start": [date(2026, 8, 6)],
                    "LOA End": [date(2026, 9, 29)],
                    "LOA Stipend Eligible": ["N"],
                    "LastEdited": [date.today()],
                }
            )
            loas = pl.concat([loas, jb_row], how="diagonal_relaxed")
        else:
            loas = loas.with_columns(
                pl.when(
                    (pl.col("TMID") == JENNIFER_BAILLY_ID)
                    & (pl.col("LOA Start") == date(2026, 8, 6))
                )
                .then(pl.lit(date(2026, 9, 29)))
                .otherwise(pl.col("LOA End"))
                .alias("LOA End")
            )

        # Alex Shayler: started 2026-10-27, open-ended
        if loas.filter(pl.col("TMID") == ALEX_SHAYLER_ID).height == 0:
            as_row = pl.DataFrame(
                {
                    "Territory ID": ["LU2010209"],
                    "TM Name": ["Alex Shayler"],
                    "TMID": [ALEX_SHAYLER_ID],
                    "LOA Start": [date(2026, 10, 27)],
                    "LOA End": [None],
                    "LOA Stipend Eligible": ["N"],
                    "LastEdited": [date.today()],
                },
                schema_overrides={"LOA End": pl.Date},
            )
            loas = pl.concat([loas, as_row], how="diagonal_relaxed")

    return loas


def apply_transfer_overrides(
    transfers: pl.DataFrame,
    data_period: str,
) -> pl.DataFrame:
    """Apply active 2026S2+ transfer overrides (after PeriodTransferDate is computed)."""
    transfers = transfers.with_columns(pl.col("EmpID").cast(str))

    # Kathy Habert effective transfer date 2026-07-01
    transfers = transfers.with_columns(
        pl.when(pl.col("EmpID") == KATHY_HABERT_ID)
        .then(pl.lit(date(2026, 7, 1)))
        .otherwise(pl.col("PeriodTransferDate"))
        .alias("PeriodTransferDate")
    )

    # Madison Wojtkowiak transfer from ISS to Injectables on 2026-11-02
    if (
        data_period == "2026S2"
        and transfers.filter(pl.col("EmpID") == MADISON_WOJTKOWIAK_ID).height == 0
    ):
        mw_row = pl.DataFrame(
            {
                "Old Territory ID": [None],
                "New Territory ID": ["LU1010103"],
                "Name": ["Madison Wojtkowiak"],
                "EmpID": [MADISON_WOJTKOWIAK_ID],
                "Transfer Date": [date(2026, 11, 2)],
                "Action": ["Transfer from ISS to Injectables role"],
                "DataPeriod": ["2026S2"],
                "Processed": ["Y"],
                "LastEdited": [date(2026, 11, 23)],
                "PeriodTransferDate": [date(2026, 11, 2)],
            },
            schema_overrides={"Old Territory ID": pl.String},
        )
        transfers = pl.concat([transfers, mw_row], how="diagonal_relaxed")

    return transfers
