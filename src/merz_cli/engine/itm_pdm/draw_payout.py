import polars as pl

from .rollup import rollup_regions_to_areas, rollup_territories_to_regions
from .state import PipelineState


def _lookup_interval_pay(
    draw_perf: pl.DataFrame,
    interval_pay: pl.DataFrame,
) -> pl.DataFrame:
    """Match each (territory, month) row to its best IntervalPay tier.

    Mirrors the SQL CROSS APPLY ordering:
      1. Prefer tiers with Draw Threshold <= Attainment (highest threshold first)
      2. Otherwise fall back to the lowest Draw Threshold above Attainment.
    """
    ip = interval_pay.select(
        pl.col("Month"),
        pl.col("Draw Threshold").cast(pl.Float64),
        pl.col("Draw").cast(pl.Float64),
        pl.col("Bonus Threshold").cast(pl.Float64),
        pl.col("Bonus").cast(pl.Float64),
    )

    indexed = draw_perf.with_row_index("_row_id")
    joined = indexed.join(ip, on="Month", how="inner")

    matched = (
        joined.with_columns(
            pl.when(pl.col("Draw Threshold") <= pl.col("Attainment"))
            .then(0)
            .otherwise(1)
            .alias("_tier_group"),
            pl.when(pl.col("Draw Threshold") <= pl.col("Attainment"))
            .then(-pl.col("Draw Threshold"))
            .otherwise(pl.col("Draw Threshold"))
            .alias("_tier_sort"),
        )
        .sort(["_row_id", "_tier_group", "_tier_sort"])
        .unique(subset=["_row_id"], keep="first")
        .drop("_row_id", "_tier_group", "_tier_sort")
    )
    return matched


def calculate_draw_payout(state: PipelineState) -> pl.DataFrame:
    """Calculate Territory, Region, and Area monthly draw & bonus payouts."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm
    roster = state.get("ValidReportRoster")

    # Filter sales to active semester
    filtered_sales = (
        state.get("ValidSalesAdjusted")
        .filter(
            (pl.col("Credit_Date") >= state.semester_start)
            & (pl.col("Credit_Date") <= state.semester_end)
        )
        .with_columns(pl.col("Credit_Date").dt.truncate("1mo").alias("Credit_Month"))
    )

    # Monthly and cumulative sales per (TerritoryID, RepType)
    monthly_sales = (
        filtered_sales.group_by("TerritoryID", "RepType", "Credit_Month")
        .agg(pl.col("Net_Value").sum())
        .sort(["TerritoryID", "RepType", "Credit_Month"])
        .with_columns(
            pl.col("Net_Value")
            .cum_sum()
            .over(["TerritoryID", "RepType"])
            .alias("CumulativeSales")
        )
    )

    # Cross join all active roster territories with all observed months
    # Keep duplicate shared-territory rows (e.g. LU1030410) so region halving & AVG match SQL
    active_terrs = roster.select("TerritoryID", "RepType")
    distinct_months = monthly_sales.select("Credit_Month").unique()
    all_terrs_month = active_terrs.join(distinct_months, how="cross")

    sales_month_cum = (
        all_terrs_month.join(
            monthly_sales,
            on=["TerritoryID", "RepType", "Credit_Month"],
            how="left",
        )
        .with_columns(
            pl.lit(state.data_period).alias("DataPeriod"),
            pl.col("Net_Value").fill_null(0.0),
            pl.col("CumulativeSales").fill_null(0.0),
        )
        .sort(["TerritoryID", "RepType", "Credit_Month"])
    )

    # Join semester goals
    goals = (
        state.get("ValidGoalsAdjustedMonthBrand")
        .group_by("TerritoryID", "DataPeriod")
        .agg(pl.col("Goal").sum())
    )

    draw_perf = (
        sales_month_cum.join(goals, on=["TerritoryID", "DataPeriod"], how="inner")
        .with_columns(
            pl.when(pl.col("Goal") == 0)
            .then(0.0)
            .otherwise((pl.col("CumulativeSales") / pl.col("Goal")).round(3))
            .alias("Attainment"),
            (pl.col("Credit_Month").dt.month() - state.semester_start.month + 1).alias(
                "Month"
            ),
        )
    )

    # Match IntervalPay thresholds
    interval_pay = state.source("IntervalPay").filter(
        pl.col("DataPeriod") == state.data_period
    )
    matched = _lookup_interval_pay(draw_perf, interval_pay)

    territory_draw = matched.with_columns(
        pl.when(pl.col("Attainment") >= pl.col("Draw Threshold"))
        .then(pl.col("Draw"))
        .otherwise(0.0)
        .alias("DrawPay"),
        pl.when(
            (pl.col("Attainment") >= pl.col("Bonus Threshold"))
            & (pl.col("RepType") == "PDS")
        )
        .then(pl.col("Bonus"))
        .otherwise(0.0)
        .alias("BonusPay"),
    ).select(
        "TerritoryID",
        "RepType",
        pl.col("Credit_Month").alias("DrawMonth"),
        "CumulativeSales",
        "Goal",
        "Attainment",
        "DrawPay",
        "BonusPay",
        (pl.col("DrawPay") + pl.col("BonusPay")).alias("IntervalPay"),
        pl.lit(h.territory).alias("Hierarchy"),
    )

    # Manager RepType lookup
    manager_rep_type = roster.select("TerritoryID", "RepType").unique(
        subset=["TerritoryID"]
    )

    # Region Draw Payout
    region_draw = (
        rollup_territories_to_regions(
            territory_draw,
            group_by=["DrawMonth"],
            sum_cols=["CumulativeSales", "Goal"],
            avg_mult_cols=["DrawPay", "BonusPay"],
            region_multiplier=cfg.region_pay_multiplier,
            shared_territories=cfg.shared_territories,
            attainment_pair=("CumulativeSales", "Goal", 3),
        )
        .join(manager_rep_type, on="TerritoryID", how="left")
        .with_columns(
            (pl.col("DrawPay") + pl.col("BonusPay")).alias("IntervalPay"),
            pl.lit(h.region).alias("Hierarchy"),
        )
        .select(
            "TerritoryID",
            "RepType",
            "DrawMonth",
            "CumulativeSales",
            "Goal",
            "Attainment",
            "DrawPay",
            "BonusPay",
            "IntervalPay",
            "Hierarchy",
        )
    )

    # Area Draw Payout
    area_draw = (
        rollup_regions_to_areas(
            region_draw,
            rd_to_ad=state.source("RDtoAD"),
            data_period=state.data_period,
            group_by=["DrawMonth"],
            sum_cols=["CumulativeSales", "Goal"],
            avg_fixed_cols=["DrawPay", "BonusPay"],
            fixed_divisors=cfg.area_fixed_divisors,
            attainment_pair=("CumulativeSales", "Goal", 3),
            round_fixed=2,
        )
        .join(manager_rep_type, on="TerritoryID", how="left")
        .with_columns(
            (pl.col("DrawPay") + pl.col("BonusPay")).alias("IntervalPay"),
            pl.lit(h.area).alias("Hierarchy"),
        )
        .select(
            "TerritoryID",
            "RepType",
            "DrawMonth",
            "CumulativeSales",
            "Goal",
            "Attainment",
            "DrawPay",
            "BonusPay",
            "IntervalPay",
            "Hierarchy",
        )
    )

    # Combine Territory (deduplicated like SQL UNION) + Region + Area, then attach EE ID
    combined = pl.concat(
        [territory_draw.unique(), region_draw, area_draw], how="vertical"
    )

    valid_draw = (
        combined.join(
            roster.select("TerritoryID", "EE ID"),
            on="TerritoryID",
            how="left",
        )
        .with_columns(
            pl.lit(state.data_period).alias("DataPeriod"),
            pl.lit(state.sales_date).alias("DataDate"),
            pl.lit(state.roster_date).alias("RosterDataDate"),
            pl.lit(state.adjustments_date).alias("AdjustmentsDataDate"),
        )
        .select(
            "DataPeriod",
            "DataDate",
            "RosterDataDate",
            "TerritoryID",
            "EE ID",
            "RepType",
            "DrawMonth",
            "CumulativeSales",
            "Goal",
            "Attainment",
            "DrawPay",
            "BonusPay",
            "IntervalPay",
            "Hierarchy",
            "AdjustmentsDataDate",
        )
        .sort(["TerritoryID", "DrawMonth"])
    )

    return state.register("ValidDrawPayout", valid_draw)
