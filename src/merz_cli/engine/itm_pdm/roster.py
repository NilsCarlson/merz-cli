from datetime import date

import polars as pl

from .overrides import (
    CHRIS_VANDYK_ID,
    apply_roster_overrides,
    apply_territory_id_overrides,
    filter_roster_terminations,
)
from .state import PipelineState


def processed_roster(
    state: PipelineState,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Build Territory, Region, Area, Nation, and combined Report Roster tables."""
    h = state.config.hierarchy
    sales_forces = [x.value for x in state.config.sales_forces]

    raw_roster = state.source("SalesRoster")
    if "DataDate" not in raw_roster.columns:
        raw_roster = raw_roster.with_columns(
            pl.lit(state.roster_date).alias("DataDate")
        )

    roster = (
        raw_roster.filter(pl.col("DataDate") == state.roster_date)
        .select(
            "DataDate",
            "TerritoryID",
            "TerritoryName",
            "TBM",
            "TBMID",
            "TBMDateHired",
            "BusinessUnit",
            "RegionID",
            "RegionName",
            "RBM",
            "RBMID",
            "Division",
            "DivisionName",
            "DBM",
            "DBMID",
            "ABM",
            "ABMID",
        )
        .filter(pl.col("BusinessUnit").is_in(sales_forces))
    )

    roster = apply_roster_overrides(roster, state.roster_date)

    # Territories
    territories = (
        apply_territory_id_overrides(roster)
        .with_columns(
            pl.lit(h.territory).alias("Hierarchy"),
            pl.col("TBMDateHired").str.to_date("%Y-%m-%d"),
        )
        .rename(
            {
                "TBM": "FullName",
                "TBMID": "EE ID",
                "TBMDateHired": "HireDate",
                "BusinessUnit": "RepType",
            }
        )
        .select(
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
        )
        .unique()
    )
    state.register("ValidTerritories", territories)

    # Regions
    regions = (
        roster.with_columns(
            pl.lit(h.region).alias("Hierarchy"),
            pl.lit(None).cast(date).alias("HireDate"),
        )
        .drop("TerritoryID", "TerritoryName")
        .rename(
            {
                "RegionID": "TerritoryID",
                "RegionName": "TerritoryName",
                "RBM": "FullName",
                "RBMID": "EE ID",
                "BusinessUnit": "RepType",
            }
        )
        .select(
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
        )
        .unique()
    )
    state.register("ValidRegions", regions)

    # Areas
    areas = (
        roster.with_columns(
            pl.lit(h.area).alias("Hierarchy"),
            pl.lit(None).cast(date).alias("HireDate"),
        )
        .drop("TerritoryID", "TerritoryName")
        .rename(
            {
                "Division": "TerritoryID",
                "DivisionName": "TerritoryName",
                "DBM": "FullName",
                "DBMID": "EE ID",
                "BusinessUnit": "RepType",
            }
        )
        .select(
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
        )
        .unique()
    )
    state.register("ValidAreas", areas)

    # Nation (US Head of Sales)
    nation = (
        roster.with_columns(
            pl.lit("USHeadOfSales").alias("TerritoryID"),
            pl.lit("US Head of Sales").alias("TerritoryName"),
            pl.lit("-".join(sales_forces)).alias("RepType"),
            pl.lit(h.nation).alias("Hierarchy"),
            pl.lit(None).cast(date).alias("HireDate"),
        )
        .rename({"ABM": "FullName", "ABMID": "EE ID"})
        .select(
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
        )
        .unique()
        .filter(pl.col("EE ID") == CHRIS_VANDYK_ID)
    )
    state.register("ValidNation", nation)

    # Combine all hierarchy levels
    combined = pl.concat([nation, areas, regions, territories], how="vertical")

    # Null out terminated employees and mark vacant territories
    terminations = filter_roster_terminations(
        state.source("Terminations"), state
    ).select(
        pl.col("EmpID").cast(str),
        pl.lit(None).cast(pl.String).alias("FullName"),
        pl.lit(None).cast(pl.String).alias("EE ID"),
        pl.lit(None).cast(pl.Date).alias("HireDate"),
    )
    report_roster = (
        combined.update(
            other=terminations,
            left_on="EE ID",
            right_on="EmpID",
            how="left",
            include_nulls=True,
        )
        .with_columns(
            pl.col("EE ID").fill_null(pl.col("TerritoryID").add("-VACANT")),
            pl.lit(state.roster_date).alias("DataDate"),
        )
        .select(
            "DataDate",
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
        )
    )
    state.register("ValidReportRoster", report_roster)

    return territories, regions, areas, nation, report_roster
