from datetime import date

import duckdb
import polars as pl


def adjusted_goals(db: duckdb.DuckDBPyConnection, roster_date: date, data_period: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    # Goal Adjustments
    adjusted = (
        db.table("GoalsMonth").pl()
        .filter(pl.col("DataPeriod") == pl.lit(data_period))
        .update(
            other=db.table("GoalsAdjustedBrandMonth").pl().rename({"Goals": "Goal"}),
            left_on=["TerritoryID", "RepType", "Brand", "Month", "DataPeriod"],
            right_on=["TerritoryID", "Business Unit", "Product", "Month", "DataPeriod"],
            how="left",
        )
    )

    # Laguna Beach Collpased Affective 9/1/2026
    # Goal adjustments for affected territories
    if roster_date >= date(2026, 9, 1):
        adjusted = adjusted.update(
            other=db.table("GoalsAdjustedBrandMonth_LagunaBeachCollapsed").pl().rename({"Goals": "Goal"}),
            left_on=["TerritoryID", "RepType", "Brand", "Month", "DataPeriod"],
            right_on=["TerritoryID", "Business Unit", "Product", "Month", "DataPeriod"],
            how="left",
        )

    # goal updates that take into affect starting in november
    if roster_date >= date(2026, 11, 1):
        adjusted = adjusted.update(
            other=db.table("GoalsAdjustedBrandMonth_October_20261119").pl().rename({"Goals": "Goal"}),
            left_on=["TerritoryID", "RepType", "Brand", "Month", "DataPeriod"],
            right_on=["TerritoryID", "BusinessUnit", "Product", "Month", "PlanPeriod"],
            how="left",
        )

        patrick_evans = (
            db.table("GoalsAdjustedBrandMonth_PatrickEvans_20261119").pl()
            .with_columns(pl.col("Month").str.to_date("%Y-%m-%d"))
            .rename({"Goals": "Goal"})
        )
        adjusted = adjusted.update(
            other=patrick_evans,
            left_on=["TerritoryID", "RepType", "Brand", "Month", "DataPeriod"],
            right_on=["TerritoryID", "Business Unit", "Product", "Month", "DataPeriod"],
            how="left",
        )
        
        wendy_forsti = (
            db.table("GoalsAdjustedBrandMonth_WendyForsti_20261119").pl()
            .with_columns(pl.col("Month").str.to_date("%Y-%m-%d"))
            .rename({"Goals": "Goal"})
        )
        adjusted = adjusted.update(
            other=wendy_forsti,
            left_on=["TerritoryID", "RepType", "Brand", "Month", "DataPeriod"],
            right_on=["TerritoryID", "Business Unit", "Product", "Month", "DataPeriod"],
            how="left",
        )

    # save clone of adjusted to return as goals_month_brand
    goals_month_brand = adjusted.select(
        "TerritoryID", "RepType", "Month", "Brand", "Goal", "DataPeriod",
    ).clone()
    # write the adjusted month brand goals to db
    db.execute(
        "CREATE OR REPLACE TABLE ValidGoalsAdjustedMonthBrand AS\n"
        "SELECT * FROM goals_month_brand;"
    )

    # combine hybrid territories
    # hybrid territories are counted as Injectables reps
    # update the RepType for the hybrids with "Injectables"
    hybrids = (
        db.sql("SELECT * FROM HybridTerritories;").pl()
        .filter(pl.col("DataPeriod") == data_period)
        .select("TerritoryID", "RepTypeInj")
        .rename({"RepTypeInj": "RepType"})
    )
    adjusted = adjusted.update(
        other=hybrids,
        left_on="TerritoryID",
        right_on="TerritoryID",
        how="left"
    )

    # calculate goals for each territory the whole semester
    adjusted = adjusted.group_by(
        "TerritoryID", "RepType", "DataPeriod"
    ).agg(pl.sum("Goal")).select(
        "TerritoryID", "RepType", "Goal", "DataPeriod"
    )

    # write the adjusted goals to db
    db.execute(
        "CREATE OR REPLACE TABLE ValidGoalsAdjusted AS\n"
        "SELECT * FROM adjusted;"
    )

    return goals_month_brand, adjusted

