import polars as pl

from .rollup import rollup_regions_to_areas, rollup_territories_to_regions
from .state import PipelineState


def _get_multiplier_denominator(state: PipelineState) -> pl.DataFrame:
    """Load persisted MultiplierDenominator for data_period, or compute it."""
    cfg = state.config.itm_pdm
    if state.has_source("MultiplierDenominator"):
        existing = state.source("MultiplierDenominator").filter(
            pl.col("DataPeriod") == state.data_period
        )
        if existing.height > 0:
            return existing.select(
                "RepType",
                pl.col("Denominator").cast(pl.Float64),
                "DataPeriod",
            )

    # Compute dynamically if not persisted for this DataPeriod
    hybrids = (
        state.source("HybridTerritories")
        .filter(pl.col("DataPeriod") == state.data_period)
        .select("TerritoryID", pl.col("RepType").alias("_Hybrid"))
    )

    non_shared = (
        state.get("ValidGoalsAdjustedMonthBrand")
        .filter(pl.col("DataPeriod") == state.data_period)
        .join(hybrids, on="TerritoryID", how="left")
        .filter(
            pl.col("_Hybrid").is_null()
            | ((pl.col("_Hybrid") == "Hybrid") & (pl.col("RepType") == "Injectables"))
        )
        .group_by("TerritoryID", "RepType")
        .agg(pl.col("Goal").sum())
        .filter(~pl.col("TerritoryID").is_in(cfg.shared_territories))
        .group_by("RepType")
        .agg(pl.col("Goal").mean().alias("Denominator"))
        .with_columns(pl.lit(state.data_period).alias("DataPeriod"))
    )

    pds_all = (
        state.get("ValidGoalsAdjusted")
        .filter(
            (pl.col("DataPeriod") == state.data_period) & (pl.col("RepType") == "PDS")
        )
        .agg(pl.col("GoalAdj").mean().alias("Denominator"))
        .with_columns(
            pl.lit("PDS-All").alias("RepType"),
            pl.lit(state.data_period).alias("DataPeriod"),
        )
        .select("RepType", "Denominator", "DataPeriod")
    )

    return pl.concat([non_shared, pds_all], how="vertical")


def calculate_curve_payout(state: PipelineState) -> pl.DataFrame:
    """Calculate Territory, Region, Area, and Nation semester curve payouts."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm
    roster = state.get("ValidReportRoster")

    pay_curve = (
        state.source("PayCurve")
        .filter(pl.col("DataPeriod") == state.data_period)
        .select(
            pl.col("Attainment").cast(pl.Float64).round(2).alias("_pc_att"),
            pl.col("Payout").cast(pl.Float64).alias("_pc_pay"),
        )
        .unique(subset=["_pc_att"])
    )
    payout_threshold = float(
        pay_curve.filter(pl.col("_pc_pay") > 0)["_pc_att"].min() or 0.0
    )

    denom_df = _get_multiplier_denominator(state)
    pds_all_rows = denom_df.filter(pl.col("RepType") == "PDS-All")
    shared_denom = (
        float(pds_all_rows["Denominator"][0]) if pds_all_rows.height > 0 else None
    )

    # Semester sales per (TerritoryID, RepType)
    semester_sales = (
        state.get("ValidSalesAdjusted")
        .filter(
            (pl.col("Credit_Date") >= state.semester_start)
            & (pl.col("Credit_Date") <= state.semester_end)
        )
        .group_by("TerritoryID", "RepType")
        .agg(pl.col("Net_Value").sum().alias("Sales"))
    )

    goals = state.get("ValidGoalsAdjusted").filter(
        pl.col("DataPeriod") == state.data_period
    )

    curve_perf = (
        goals.join(semester_sales, on=["TerritoryID", "RepType"], how="left")
        .with_columns(pl.col("Sales").fill_null(0.0))
        .rename({"GoalAdj": "Goal"})
        .with_columns(
            pl.when(pl.col("Goal") == 0)
            .then(0.0)
            .otherwise((pl.col("Sales") / pl.col("Goal")).round(3))
            .alias("Attainment")
        )
        .with_columns(
            ((pl.col("Attainment") * 100.0).floor() / 100.0).round(2).alias("alow"),
            ((pl.col("Attainment") * 100.0).ceil() / 100.0).round(2).alias("ahigh"),
        )
    )

    # Linear interpolation on PayCurve
    interpolated = (
        curve_perf.join(
            pay_curve.rename({"_pc_att": "alow", "_pc_pay": "plow"}),
            on="alow",
            how="left",
        )
        .join(
            pay_curve.rename({"_pc_att": "ahigh", "_pc_pay": "phigh"}),
            on="ahigh",
            how="left",
        )
        .with_columns(
            pl.when(pl.col("Attainment") < payout_threshold)
            .then(0.0)
            .when(pl.col("alow") == pl.col("ahigh"))
            .then(pl.col("plow"))
            .otherwise(
                pl.col("plow")
                + (
                    (pl.col("phigh") - pl.col("plow"))
                    * (pl.col("Attainment") - pl.col("alow"))
                    / (pl.col("ahigh") - pl.col("alow"))
                )
            )
            .fill_null(0.0)
            .alias("RawPayPercent")
        )
    )

    # Apply Payout Multiplier (capped at 3.0 for 2026S2+)
    with_mult = (
        interpolated.join(
            denom_df.select("RepType", "Denominator"),
            on="RepType",
            how="inner",
        )
        .with_columns(
            pl.when(
                pl.col("TerritoryID").is_in(cfg.shared_territories)
                & pl.lit(shared_denom is not None)
            )
            .then(pl.lit(shared_denom if shared_denom is not None else 1.0))
            .otherwise(pl.col("Denominator"))
            .alias("Denominator")
        )
        .with_columns(
            pl.when(pl.col("Goal") > pl.col("Denominator"))
            .then(pl.min_horizontal(pl.lit(3.0), pl.col("Goal") / pl.col("Denominator")))
            .otherwise(1.0)
            .alias("PayMulti")
        )
        .with_columns(
            pl.when(pl.col("RawPayPercent") < 1.0)
            .then(pl.col("RawPayPercent"))
            .otherwise(1.0 + ((pl.col("RawPayPercent") - 1.0) * pl.col("PayMulti")))
            .alias("PayPercent")
        )
    )

    # Join TargetPay (Level 1)
    target_pay = (
        state.source("TargetPay")
        .filter((pl.col("DataPeriod") == state.data_period) & (pl.col("Level") == 1))
        .select("RepType", pl.col("TargetPay").cast(pl.Float64))
    )

    territory_curve = (
        with_mult.join(target_pay, on="RepType", how="left")
        .with_columns(
            (pl.col("TargetPay") * pl.col("PayPercent")).round(2).alias("Payout"),
            (
                (pl.col("TargetPay") * pl.col("PayPercent")).round(2)
                - (pl.col("TargetPay") * pl.col("RawPayPercent")).round(2)
            ).alias("MultiplierPayout"),
            pl.lit(h.territory).alias("Hierarchy"),
        )
        .select(
            "TerritoryID",
            "RepType",
            "Sales",
            "Goal",
            "Attainment",
            "RawPayPercent",
            "PayPercent",
            "TargetPay",
            "MultiplierPayout",
            "Payout",
            "Hierarchy",
        )
    )

    # Expand territory_curve to active roster rows so shared territories (e.g. LU1030410)
    # have 2 rows for Region AVG weighting, while rollup takes max(Sales/Goal) per territory.
    terr_roster_rows = roster.filter(pl.col("Hierarchy") == h.territory).select(
        "TerritoryID", "EE ID"
    )
    territory_curve_for_region = terr_roster_rows.join(
        territory_curve, on="TerritoryID", how="inner"
    )

    # Region Curve Payout
    region_curve = (
        rollup_territories_to_regions(
            territory_curve_for_region,
            group_by=["RepType"],
            sum_cols=["Sales", "Goal"],
            avg_plain_cols=["RawPayPercent", "PayPercent"],
            avg_mult_cols=["TargetPay", "MultiplierPayout", "Payout"],
            region_multiplier=cfg.region_pay_multiplier,
            attainment_pair=("Sales", "Goal", None),
            round_avg_mult=2,
        )
        .with_columns(pl.lit(h.region).alias("Hierarchy"))
        .select(
            "TerritoryID",
            "RepType",
            "Sales",
            "Goal",
            "Attainment",
            "RawPayPercent",
            "PayPercent",
            "TargetPay",
            "MultiplierPayout",
            "Payout",
            "Hierarchy",
        )
    )

    # Area Curve Payout
    area_curve = (
        rollup_regions_to_areas(
            region_curve,
            rd_to_ad=state.source("RDtoAD"),
            data_period=state.data_period,
            group_by=["RepType"],
            sum_cols=["Sales", "Goal"],
            avg_plain_cols=["RawPayPercent", "PayPercent", "TargetPay"],
            avg_fixed_cols=["MultiplierPayout", "Payout"],
            fixed_divisors=cfg.area_fixed_divisors,
            attainment_pair=("Sales", "Goal", None),
            round_fixed=2,
        )
        .with_columns(
            pl.col("TargetPay").round(2),
            pl.lit(h.area).alias("Hierarchy"),
        )
        .select(
            "TerritoryID",
            "RepType",
            "Sales",
            "Goal",
            "Attainment",
            "RawPayPercent",
            "PayPercent",
            "TargetPay",
            "MultiplierPayout",
            "Payout",
            "Hierarchy",
        )
    )

    # Nation Curve Payout (US Head of Sales)
    nation_sales = float(territory_curve["Sales"].sum() or 0.0)
    nation_goal = float(territory_curve["Goal"].sum() or 0.0)
    nation_att = (nation_sales / nation_goal) if nation_goal != 0 else 0.0
    nation_payout = (
        cfg.nation_target_pay
        if nation_att >= 1.0
        else round(nation_att, 3) * cfg.nation_target_pay
    )
    nation_curve = pl.DataFrame(
        {
            "TerritoryID": ["USHeadOfSales"],
            "RepType": ["Injectables-PDS"],
            "Sales": [nation_sales],
            "Goal": [nation_goal],
            "Attainment": [nation_att],
            "RawPayPercent": [float(territory_curve["RawPayPercent"].mean() or 0.0)],
            "PayPercent": [float(territory_curve["PayPercent"].mean() or 0.0)],
            "TargetPay": [cfg.nation_target_pay],
            "MultiplierPayout": [0.0],
            "Payout": [nation_payout],
            "Hierarchy": pl.Series([h.nation], dtype=pl.Int32),
        }
    )

    combined = pl.concat(
        [territory_curve, region_curve, area_curve, nation_curve], how="vertical"
    )

    valid_curve = (
        combined.join(
            roster.select("TerritoryID", "EE ID"),
            on="TerritoryID",
            how="left",
        )
        .with_columns(
            pl.lit(state.sales_date).alias("DataDate"),
            pl.lit(state.roster_date).alias("RosterDataDate"),
            pl.lit(state.data_period).alias("DataPeriod"),
        )
        .select(
            "DataDate",
            "RosterDataDate",
            "DataPeriod",
            "TerritoryID",
            "EE ID",
            "RepType",
            "Hierarchy",
            "Sales",
            "Goal",
            "Attainment",
            "RawPayPercent",
            "PayPercent",
            "TargetPay",
            "MultiplierPayout",
            "Payout",
        )
    )

    return state.register("ValidCurvePayout", valid_curve)
