"""Final payout & President's Club output formatters.

Schemas match the target Excel workbooks:
  - Interval Payout: FY2027S1 - INJ - PDM - M4 Payout v4
  - President's Club: FY2027S1 - INJ - PDM - M4 PCLUB v3
  - Semester-End Payout: FY2026S2 - INJ & PDM - M6 Payout v10 (base fields + M6 TODOs)
"""

from datetime import date

import polars as pl

from .state import PipelineState


def format_interval_payout(state: PipelineState) -> pl.DataFrame:
    """Format monthly threshold/draw payout table matching the M{n} Payout Excel schema."""
    interval_date = date(state.roster_date.year, state.roster_date.month, 1)
    month_num = state.semester_month_num
    total_col = f"Total M{month_num} Payout"

    roster = state.get("ValidReportRoster")
    draw_m = state.get("ValidDrawPayout").filter(pl.col("DrawMonth") == interval_date)
    elig_m = state.get("ValidEligDrawPayout").filter(
        pl.col("DrawMonth") == interval_date
    )
    catchup = state.get("ValidCatchUpPayout")

    # Current-month manual adjustments
    manual_adj = (
        state.source("ManualAdjustments")
        .filter(
            (pl.col("DataPeriod") == state.data_period)
            & (pl.col("IntervalDate") == interval_date)
        )
        .with_columns(pl.col("EmployeeID").cast(pl.String).alias("EE ID"))
        .group_by("EE ID")
        .agg(pl.col("Adjustment Amount").cast(pl.Float64).sum().alias("ManualAdjustment"))
    )

    formatted = (
        roster.select("TerritoryID", "TerritoryName", "FullName", "EE ID")
        .join(
            draw_m.select("EE ID", "CumulativeSales", "Goal", "Attainment").unique(
                subset=["EE ID"]
            ),
            on="EE ID",
            how="left",
        )
        .join(
            elig_m.select("EE ID", "EligDrawPay", "EligBonusPay").unique(
                subset=["EE ID"]
            ),
            on="EE ID",
            how="left",
        )
        .join(
            catchup.select("EE ID", "CatchUpPay").unique(subset=["EE ID"]),
            on="EE ID",
            how="left",
        )
        .join(manual_adj, on="EE ID", how="left")
        .with_columns(
            pl.col("EligDrawPay").fill_null(0.0),
            pl.col("CatchUpPay").fill_null(0.0),
            pl.col("EligBonusPay").fill_null(0.0),
            pl.col("ManualAdjustment").fill_null(0.0),
        )
        .with_columns(
            (
                pl.col("EligDrawPay")
                + pl.col("CatchUpPay")
                + pl.col("EligBonusPay")
                + pl.col("ManualAdjustment")
            ).alias(total_col)
        )
        .select(
            pl.col("TerritoryID").alias("Territory ID"),
            pl.col("TerritoryName").alias("Territory Name"),
            pl.col("FullName").alias("Employee Name"),
            pl.col("EE ID").alias("Employee ID"),
            pl.col("CumulativeSales").alias("Sales"),
            pl.col("Goal").alias("Goal"),
            pl.col("Attainment").alias("Attainment"),
            pl.col("EligDrawPay").alias("Draw Payout"),
            pl.col("CatchUpPay").alias("Catch Up Clause Payment"),
            pl.col("EligBonusPay").alias("Kicker"),
            pl.col("ManualAdjustment").alias("Manual Adjustments"),
            pl.col(total_col),
        )
        .sort(["Territory ID", "Employee ID"])
    )

    return state.register("ValidIntervalPayoutFormat", formatted)


def format_presidents_club(state: PipelineState) -> pl.DataFrame:
    """Format President's Club leaderboard matching the M{n} PCLUB Excel schema."""
    h = state.config.hierarchy
    pclub = state.get("ValidPresidentsClub")
    roster = state.get("ValidReportRoster")

    # Map sales force value -> short team name (Injectables -> ITM, PDS -> PDM)
    sf_map = {sf.value: sf.name for sf in state.config.sales_forces}
    hier_map = {
        h.territory: "TM",
        h.region: "RD",
        h.area: "AD",
        h.nation: "Nation",
    }

    roster_info = roster.select("TerritoryID", "EE ID", "TerritoryName", "FullName").unique(
        subset=["TerritoryID", "EE ID"]
    )

    # Enrich Capital RDs (RegionID/RegionName/RBM) and Tom Maxwell (Area/AreaName/ABM)
    # from SalesRoster since ValidReportRoster only contains Injectables/PDS.
    if state.has_source("SalesRoster"):
        sr = state.source("SalesRoster")
        cap_rd_info = (
            sr.filter(
                (pl.col("BusinessUnit") == "Capital")
                & pl.col("RegionID").is_not_null()
            )
            .select(
                pl.col("RegionID").cast(pl.String).str.strip_chars().alias("TerritoryID"),
                pl.col("RBMID").cast(pl.String).str.strip_chars().alias("EE ID"),
                pl.col("RegionName").cast(pl.String).alias("TerritoryName"),
                pl.col("RBM").cast(pl.String).alias("FullName"),
            )
            .unique(subset=["TerritoryID", "EE ID"])
        )
        tom_ad_info = (
            sr.filter(
                (pl.col("BusinessUnit") == "CORPORATE ACCOUNTS")
                & (pl.col("Area") == "LU3000000")
            )
            .select(
                pl.col("Area").cast(pl.String).str.strip_chars().alias("TerritoryID"),
                pl.col("ABMID").cast(pl.String).str.strip_chars().alias("EE ID"),
                pl.col("AreaName").cast(pl.String).alias("TerritoryName"),
                pl.col("ABM").cast(pl.String).alias("FullName"),
            )
            .unique(subset=["TerritoryID", "EE ID"])
        )
        roster_info = pl.concat(
            [roster_info, cap_rd_info, tom_ad_info], how="vertical"
        ).unique(subset=["TerritoryID", "EE ID"], keep="first")

    select_cols = [
        pl.col("Sales Team"),
        pl.col("TerritoryID").alias("Territory ID"),
        pl.col("TerritoryName").alias("Territory Name"),
        pl.col("HierarchyLabel").alias("Hierarchy"),
        pl.col("FullName").alias("Employee"),
        pl.col("EE ID").alias("Employee ID"),
        pl.col("EligibilityLabel").alias("Eligibility"),
        pl.col("Volume").alias("YTD Sales"),
        pl.col("Goal").alias("YTD Goal"),
        pl.col("Attainment").alias("YTD Attainment"),
        pl.col("VolumeRank").alias("Sales Rank"),
        pl.col("AttainmentRank").alias("Attainment Rank"),
        pl.col("Score").alias("Score"),
        pl.col("Rank").alias("Rank"),
    ]
    if "RankingGroup" in pclub.columns:
        select_cols.append(pl.col("RankingGroup").alias("Ranking Group"))

    formatted = (
        pclub.filter(pl.col("Eligibility") == 1)
        .join(roster_info, on=["TerritoryID", "EE ID"], how="left")
        .with_columns(
            pl.col("RepType").replace(sf_map).alias("Sales Team"),
            pl.col("Hierarchy")
            .cast(pl.String)
            .replace({str(k): v for k, v in hier_map.items()})
            .alias("HierarchyLabel"),
            pl.when(pl.col("Eligibility") == 1)
            .then(pl.lit("Yes"))
            .otherwise(pl.lit("No"))
            .alias("EligibilityLabel"),
        )
        .select(select_cols)
        .sort(["Territory ID", "Employee ID"])
    )

    return state.register("ValidPresidentsClubFormat", formatted)


def format_semester_payout(state: PipelineState) -> pl.DataFrame:
    """Format Semester-End (M6) payout table matching the M6 Payout Excel schema.

    Base fields (sales, goals, curve/land payout, prior paid draws/kickers,
    manual adjustments, inline promotion points/title) are populated; M6-specific
    consistency & kicker bonus columns are initialized to 0.0 as TODO placeholders.
    """
    roster = state.get("ValidReportRoster")
    curve = state.get("ValidCurvePayout")
    elig_curve_sep = state.get("ValidEligCurvePayoutTransfersSeparate")
    elig_sep = state.get("ValidFullEligibilityTransfersSeparate")
    inline_promo = state.get("ValidInlinePromotion")

    # Prior Paid draws & kickers within semester
    paid = (
        state.source("Paid")
        .filter(
            (pl.col("DataPeriod") == state.data_period)
            & (pl.col("PayDate") >= state.semester_start)
            & (pl.col("PayDate") <= state.semester_end)
        )
        .with_columns(pl.col("EE ID").cast(pl.String))
    )
    paid_draws = (
        paid.filter(pl.col("PayType").str.contains("Draw|CatchUp"))
        .group_by("EE ID")
        .agg(pl.col("Amount").cast(pl.Float64).sum().alias("DrawPay"))
    )
    paid_kickers = (
        paid.filter(pl.col("PayType") == "IntervalKicker")
        .group_by("EE ID")
        .agg(pl.col("Amount").cast(pl.Float64).sum().alias("BonusPay"))
    )

    # Manual adjustments: M6 month vs prior months in semester
    ma = (
        state.source("ManualAdjustments")
        .filter(pl.col("DataPeriod") == state.data_period)
        .with_columns(pl.col("EmployeeID").cast(pl.String).alias("EE ID"))
    )
    m6_ma = (
        ma.filter(pl.col("IntervalDate").dt.month() == state.semester_end.month)
        .group_by("EE ID")
        .agg(pl.col("Adjustment Amount").cast(pl.Float64).sum().alias("M6ManualAdj"))
    )
    prev_ma = (
        ma.filter(pl.col("IntervalDate").dt.month() < state.semester_end.month)
        .group_by("EE ID")
        .agg(pl.col("Adjustment Amount").cast(pl.Float64).sum().alias("PrevManualAdj"))
    )

    # Land payout, transfer-weighted multiplier payout, and semester achievement
    land_pay = (
        elig_curve_sep.join(
            elig_sep.select("EE ID", "TerritoryID", "TransferEligibility").unique(
                subset=["EE ID", "TerritoryID"]
            ),
            on=["EE ID", "TerritoryID"],
            how="inner",
        )
        .join(
            curve.select("TerritoryID", "MultiplierPayout").unique(
                subset=["TerritoryID"]
            ),
            on="TerritoryID",
            how="left",
        )
        .with_columns(
            (pl.col("LandPayout") * pl.col("TransferEligibility")).alias(
                "TransferLandPayout"
            ),
            (
                pl.col("MultiplierPayout").fill_null(0.0)
                * pl.col("TransferEligibility")
            ).alias("TransferMultiplierPayout"),
        )
        .group_by("EE ID")
        .agg(
            pl.col("Eligibility").sum(),
            pl.col("TransferEligibility").sum(),
            pl.col("Payout").sum(),
            pl.col("TransferMultiplierPayout").sum().alias("MultiplierPayout"),
            pl.col("TransferLandPayout").sum().alias("LandPayout"),
        )
        .with_columns(
            pl.when(pl.col("Payout") > pl.col("LandPayout"))
            .then(pl.col("Payout"))
            .when(pl.col("TransferEligibility") == 0)
            .then(0.0)
            .otherwise(
                pl.col("LandPayout")
                * (pl.col("Eligibility") / pl.col("TransferEligibility"))
            )
            .alias("SemesterAchievement")
        )
    )

    promo_lookup = inline_promo.select(
        "EE ID",
        pl.col("Points").alias("Promotion Points"),
        pl.col("LevelName").alias("Title"),
    ).unique(subset=["EE ID"])

    formatted = (
        roster.select("TerritoryID", "TerritoryName", "FullName", "EE ID")
        .join(
            curve.select("EE ID", "Sales", "Goal", "Attainment").unique(
                subset=["EE ID"]
            ),
            on="EE ID",
            how="left",
        )
        .join(paid_draws, on="EE ID", how="left")
        .join(paid_kickers, on="EE ID", how="left")
        .join(
            land_pay.select(
                "EE ID", "Eligibility", "SemesterAchievement", "MultiplierPayout"
            ),
            on="EE ID",
            how="left",
        )
        .join(prev_ma, on="EE ID", how="left")
        .join(m6_ma, on="EE ID", how="left")
        .join(promo_lookup, on="EE ID", how="left")
        .with_columns(
            pl.col("Eligibility").fill_null(0.0),
            pl.col("DrawPay").fill_null(0.0),
            pl.col("BonusPay").fill_null(0.0),
            pl.col("SemesterAchievement").fill_null(0.0),
            pl.col("MultiplierPayout").fill_null(0.0),
            pl.col("PrevManualAdj").fill_null(0.0),
            pl.col("M6ManualAdj").fill_null(0.0),
            # TODO: M6 kicker payment, S1/S2 consistency bonuses, annual/S2 kicker bonus
            pl.lit(0.0).alias("M6 Kicker Payment"),
            pl.lit(0.0).alias("S1 Payout"),
            pl.lit(0).alias("S1 Consistency Eligibility"),
            pl.lit(0.0).alias("S1 Consistency Bonus"),
            pl.lit(0.0).alias("S2 Consistency Bonus"),
            pl.lit(0.0).alias("Annual/S2 Kicker Bonus"),
        )
        .with_columns(
            (
                pl.max_horizontal(
                    pl.lit(0.0),
                    pl.col("SemesterAchievement") - pl.col("DrawPay"),
                )
                + pl.col("M6ManualAdj")
            ).alias("M6 Payout"),
            (
                pl.max_horizontal(
                    pl.col("DrawPay") + pl.col("BonusPay"),
                    pl.col("SemesterAchievement") + pl.col("BonusPay"),
                )
                + pl.col("M6ManualAdj")
                + pl.col("PrevManualAdj")
            ).alias("Total Semester Payout"),
        )
        .select(
            pl.col("TerritoryID").alias("Territory ID"),
            pl.col("TerritoryName").alias("Territory Name"),
            pl.col("FullName").alias("Employee Name"),
            pl.col("EE ID").alias("Employee ID"),
            pl.col("Eligibility"),
            pl.col("Sales"),
            pl.col("Goal"),
            pl.col("Attainment"),
            pl.col("DrawPay").alias("Draw and Catch-Up Payments"),
            pl.col("BonusPay").alias("Kicker Payments"),
            pl.col("M6 Kicker Payment"),
            pl.col("SemesterAchievement").alias("Semester Achievement"),
            pl.col("MultiplierPayout").alias("Multiplier Payout"),
            pl.col("PrevManualAdj").alias("Previous Manual Adjustments"),
            pl.col("M6ManualAdj").alias("M6 Manual Adjustments"),
            pl.col("S1 Payout"),
            pl.col("S1 Consistency Eligibility"),
            pl.col("S1 Consistency Bonus"),
            pl.col("S2 Consistency Bonus"),
            pl.col("Annual/S2 Kicker Bonus"),
            pl.col("M6 Payout"),
            pl.col("Total Semester Payout"),
            pl.col("Promotion Points"),
            pl.col("Title"),
        )
        .sort(["Territory ID", "Employee ID"])
    )

    return state.register("ValidSemesterPayoutFormat", formatted)


def format_payouts(state: PipelineState) -> dict[str, pl.DataFrame]:
    """Produce formatted Payout and President's Club output tables."""
    outputs: dict[str, pl.DataFrame] = {}
    outputs["Payout"] = (
        format_semester_payout(state)
        if state.is_semester_end
        else format_interval_payout(state)
    )
    outputs["PCLUB"] = format_presidents_club(state)
    return outputs
