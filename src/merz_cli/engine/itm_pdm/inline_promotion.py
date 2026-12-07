from datetime import date

from dateutil.relativedelta import relativedelta
import polars as pl

from .state import PipelineState


def _quarter_start_and_prev_period(
    roster_date: date,
    semester_start: date,
    data_period: str,
) -> tuple[date, str]:
    month_in_sem = roster_date.month - semester_start.month + 1
    if month_in_sem > 3:
        return semester_start + relativedelta(months=3), data_period

    year = int(data_period[:4])
    prev_period = f"{year - 1}S2" if data_period.endswith("1") else f"{year}S1"
    return semester_start, prev_period


def calculate_inline_promotion(state: PipelineState) -> pl.DataFrame:
    """Calculate cumulative inline promotion points and map to promotion levels."""
    elig_sep = state.get("ValidFullEligibilityTransfersSeparate")
    curve = state.get("ValidCurvePayout")
    pclub = state.get("ValidPresidentsClub")

    quarter_start, prev_period = _quarter_start_and_prev_period(
        state.roster_date, state.semester_start, state.data_period
    )

    # Combine employee eligibility across transfer territories (keep current territory for display)
    emp_elig_sum = elig_sep.group_by("EE ID", "Hierarchy").agg(
        pl.col("Eligibility").sum().alias("Eligibility")
    )
    current_terr = (
        elig_sep.filter(
            ~pl.col("FullName").fill_null("").str.contains("OLD TERRITORY")
        )
        .select("EE ID", "Hierarchy", "TerritoryID")
        .unique(subset=["EE ID", "Hierarchy"])
    )
    elig_combined = emp_elig_sum.join(
        current_terr, on=["EE ID", "Hierarchy"], how="left"
    ).with_columns(
        pl.when(pl.col("Eligibility") < 1.0).then(0).otherwise(1).alias("Eligibility")
    )

    # Look up prior-quarter/semester points if historical snapshot is cached
    hist_promo_table = (
        "HistoricalInlinePromotion"
        if state.has_source("HistoricalInlinePromotion")
        else (
            "ValidInlinePromotion"
            if state.has_source("ValidInlinePromotion")
            else None
        )
    )
    if hist_promo_table is not None:
        hist = state.source(hist_promo_table).filter(
            (pl.col("DataPeriod") == prev_period)
            & (pl.col("RosterDataDate") < quarter_start)
        )
        if hist.height > 0:
            max_rd = hist["RosterDataDate"].max()
            hist_latest_rd = hist.filter(pl.col("RosterDataDate") == max_rd)
            max_sd = hist_latest_rd["DataDate"].max()
            prev_points_df = (
                hist_latest_rd.filter(pl.col("DataDate") == max_sd)
                .with_columns(pl.col("EE ID").cast(pl.String))
                .select("EE ID", pl.col("Points").cast(pl.Int64).alias("PrevPoints"))
                .unique(subset=["EE ID"])
            )
        else:
            prev_points_df = None
    else:
        prev_points_df = None

    if prev_points_df is not None:
        inline_elig = elig_combined.join(
            prev_points_df, on="EE ID", how="left"
        ).with_columns(pl.col("PrevPoints").fill_null(0))
    else:
        inline_elig = elig_combined.with_columns(
            pl.lit(0).cast(pl.Int64).alias("PrevPoints")
        )

    # Join current curve payout attainment and award period attainment points
    curve_lookup = curve.select(
        "EE ID", "TerritoryID", "RepType", "Hierarchy", "Attainment"
    ).unique(subset=["EE ID"])

    att_points = inline_elig.join(
        curve_lookup, on="EE ID", how="left", suffix="_cp"
    ).with_columns(
        pl.coalesce(pl.col("TerritoryID_cp"), pl.col("TerritoryID")).alias(
            "TerritoryID"
        ),
        pl.coalesce(pl.col("Hierarchy_cp"), pl.col("Hierarchy")).alias("Hierarchy"),
    )

    if state.data_period == "2026S2":
        if state.roster_date < date(2026, 10, 1):
            earned_expr = (
                pl.when((pl.col("Attainment") >= 0.5) & (pl.col("Eligibility") == 1))
                .then(1)
                .otherwise(0)
            )
        else:
            earned_expr = (
                pl.when((pl.col("Attainment") >= 1.0) & (pl.col("Eligibility") == 1))
                .then(1)
                .otherwise(0)
            )
    else:
        # 2027S1+ standard rule: >= 100% -> 2 pts, >= 95% -> 1 pt
        earned_expr = (
            pl.when((pl.col("Attainment") >= 1.0) & (pl.col("Eligibility") == 1))
            .then(2)
            .when((pl.col("Attainment") >= 0.95) & (pl.col("Eligibility") == 1))
            .then(1)
            .otherwise(0)
        )

    att_points = att_points.with_columns(
        (pl.col("PrevPoints") + earned_expr).cast(pl.Int64).alias("Points")
    )

    # For S1 (H2 of FY, e.g. 2027S1+): add full-year catch-up points + PClub Qualify point
    if state.data_period.endswith("1"):
        pclub_lookup = pclub.select(
            "EE ID",
            pl.col("Attainment").alias("_pc_att"),
            pl.col("Eligibility").alias("_pc_elig"),
            pl.col("Qualify").cast(pl.Int64).alias("_pc_qualify"),
        ).unique(subset=["EE ID"])

        att_points = att_points.join(pclub_lookup, on="EE ID", how="left")

        if state.has_source("ValidCurvePayout"):
            prev_curve = state.source("ValidCurvePayout").filter(
                pl.col("DataPeriod") == prev_period
            )
            if prev_curve.height > 0:
                max_sd = prev_curve["DataDate"].max()
                prev_curve_latest = (
                    prev_curve.filter(pl.col("DataDate") == max_sd)
                    .with_columns(pl.col("EE ID").cast(pl.String))
                    .select("EE ID", pl.col("Attainment").alias("_prev_att"))
                    .unique(subset=["EE ID"])
                )
                att_points = att_points.join(
                    prev_curve_latest, on="EE ID", how="left"
                ).with_columns(
                    (
                        pl.col("Points")
                        + pl.when(
                            (pl.col("_pc_att") >= 1.0) & (pl.col("_pc_elig") == 1)
                        )
                        .then(
                            pl.when(pl.col("_prev_att") < 0.95)
                            .then(2)
                            .when(pl.col("_prev_att") < 1.0)
                            .then(1)
                            .otherwise(0)
                        )
                        .otherwise(0)
                    ).alias("Points")
                )

        att_points = att_points.with_columns(
            (pl.col("Points") + pl.col("_pc_qualify").fill_null(0)).alias("Points")
        )

    # Map Points to InlinePromotionLevels
    levels = state.source("InlinePromotionLevels").filter(
        pl.col("DataPeriod") == state.data_period
    )

    promo_base = att_points.select(
        "TerritoryID", "EE ID", "RepType", "Hierarchy", "Points"
    ).with_row_index("_row_id")

    matched_levels = (
        promo_base.join(
            levels.select("PointsStart", "PointsEnd", "Level", "LevelName"),
            how="cross",
        )
        .filter(pl.col("PointsStart") <= pl.col("Points"))
        .sort(["_row_id", "PointsEnd"], descending=[False, True])
        .unique(subset=["_row_id"], keep="first")
        .select("_row_id", "Level", "LevelName")
    )

    valid_inline = (
        promo_base.join(matched_levels, on="_row_id", how="left")
        .drop("_row_id")
        .with_columns(
            pl.lit(state.data_period).alias("DataPeriod"),
            pl.lit(state.sales_date).alias("DataDate"),
            pl.lit(state.roster_date).alias("RosterDataDate"),
        )
        .select(
            "DataPeriod",
            "DataDate",
            "RosterDataDate",
            "TerritoryID",
            "EE ID",
            "RepType",
            "Hierarchy",
            "Points",
            "Level",
            "LevelName",
        )
    )

    return state.register("ValidInlinePromotion", valid_inline)
