import polars as pl

from .overrides import apply_goal_overrides, filter_goal_adjustments_for_period
from .state import PipelineState


def adjusted_goals(state: PipelineState) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Apply goal adjustments and hybrid territory rollup for the active period."""
    goal_adj = filter_goal_adjustments_for_period(
        state.source("GoalsAdjustedBrandMonth").filter(
            pl.col("DataPeriod") == pl.lit(state.data_period)
        ),
        state,
    )

    adjusted = (
        state.source("GoalsMonth")
        .filter(pl.col("DataPeriod") == pl.lit(state.data_period))
        .update(
            other=goal_adj.rename({"Goals": "Goal"}),
            left_on=["TerritoryID", "RepType", "Brand", "Month", "DataPeriod"],
            right_on=["TerritoryID", "Business Unit", "Product", "Month", "DataPeriod"],
            how="left",
        )
    )

    adjusted = apply_goal_overrides(adjusted, state)

    goals_month_brand = adjusted.select(
        "TerritoryID", "RepType", "Month", "Brand", "Goal", "DataPeriod"
    ).clone()
    state.register("ValidGoalsAdjustedMonthBrand", goals_month_brand)

    # Combine hybrid territories into Injectables
    hybrids = (
        state.source("HybridTerritories")
        .filter(pl.col("DataPeriod") == state.data_period)
        .select("TerritoryID", pl.col("RepTypeInj").alias("RepType"))
    )
    adjusted = adjusted.update(
        other=hybrids,
        left_on="TerritoryID",
        right_on="TerritoryID",
        how="left",
    )

    goals_adjusted = (
        adjusted.group_by("TerritoryID", "RepType", "DataPeriod")
        .agg(pl.sum("Goal").alias("GoalAdj"))
        .select("TerritoryID", "RepType", "GoalAdj", "DataPeriod")
    )
    state.register("ValidGoalsAdjusted", goals_adjusted)

    return goals_month_brand, goals_adjusted
