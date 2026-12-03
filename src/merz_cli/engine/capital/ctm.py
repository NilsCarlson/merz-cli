from datetime import date

import polars as pl

from merz_cli.utils import (
    parse_data_period,
    parse_fiscal_quarter,
    parse_fiscal_semester,
)


def calculate_ctm(
    payout_month: date,
    roster: pl.DataFrame,
    current_data_commission: pl.DataFrame,
    previous_data_commission: pl.DataFrame,
    ctm_sale_count_goal: pl.DataFrame,
):
    ctms_only = roster.filter(~pl.col("TerritoryName").str.contains("CSS")).unique()
    all_months = current_data_commission.select("Year-Mo").unique()
    all_ctms_all_months = ctms_only.join(all_months, how="cross")

    ctm_current_initial_commission = (
        current_data_commission.filter(pl.col("Emp ID").is_not_null())
        .group_by("Emp ID", "Year-Mo")
        .agg(
            pl.col("Count").sum(),
            pl.col("Merz Revenue").sum().alias("Merz Revenue"),
            pl.col("UX Initial Revenue").sum().alias("UX Initial Revenue"),
            pl.col("UX Initial Commission").sum().alias("UX Initial Commission"),
            pl.col("UPG Revenue").sum().alias("UPG Revenue"),
            pl.col("UPG Initial Commission").sum().alias("UPG Initial Commission"),
        )
        .filter(pl.col("Year-Mo").is_not_null())
        .join(
            other=all_ctms_all_months.rename({"TBMID": "Emp ID"}).select(
                "Emp ID", "Year-Mo"
            ),
            left_on=["Emp ID", "Year-Mo"],
            right_on=["Emp ID", "Year-Mo"],
            how="right",
        )
    )

    ctm_current_catchup_commission = (
        current_data_commission.filter(pl.col("Emp ID").is_not_null())
        .group_by("Emp ID", "Catch-Up Month")
        .agg(
            pl.col("Catch-Up UPG Revenue").sum().alias("Catch-Up UPG Revenue"),
            pl.col("UX CatchUp Commission").sum().alias("UX CatchUp Commission"),
            pl.col("UPG CatchUp Commission").sum().alias("UPG CatchUp Commission"),
            pl.col("UX Catch-Up Revenue").sum().alias("Catch-Up UX Revenue"),
        )
        .filter(pl.col("Catch-Up Month").is_not_null())
    )

    ctm_current_commission = ctm_current_initial_commission.join(
        other=ctm_current_catchup_commission,
        left_on=["Emp ID", "Year-Mo"],
        right_on=["Emp ID", "Catch-Up Month"],
        how="left",
    )

    ctm_previous_catchup_commission = (
        previous_data_commission.filter(pl.col("Emp ID").is_not_null())
        .group_by("Emp ID", "Catch-Up Month")
        .agg(
            pl.col("Catch-Up UX Revenue").sum().alias("Catch-Up UX Revenue"),
            pl.col("UX CatchUp Commission").sum().alias("UX CatchUp Commission"),
            pl.col("Catch-Up UPG Revenue").sum().alias("Catch-Up UPG Revenue"),
            pl.col("UPG CatchUp Commission").sum().alias("UPG CatchUp Commission"),
        )
        .filter(pl.col("Catch-Up Month").is_not_null())
        .join(
            other=all_ctms_all_months.rename(
                {"TBMID": "Emp ID", "Year-Mo": "Catch-Up Month"}
            ).select("Emp ID", "Catch-Up Month"),
            left_on=["Emp ID", "Catch-Up Month"],
            right_on=["Emp ID", "Catch-Up Month"],
            how="right",
        )
    )


    ### ADJUSTMENT
    # victor had a sales mismarked as upgrade UPG when it shouldve been a UX sale
    # in june of 2026. because he got 7% upgrade commission then but shouldve gotten
    # 11% he gets a manual commisssion adjustment
    # NOTE: this is included in RD and AD because it is tied to a transaction
    victor_hernandez_id = 802664
    victor_hernandez_october_adjustment = 718.24
    if payout_month == date(2026, 10, 1):
        ctm_previous_catchup_commission = (
            ctm_previous_catchup_commission
            .with_columns(
                pl.when(pl.col("Emp ID") == victor_hernandez_id)
                .then(pl.col("UX CatchUp Commission") + victor_hernandez_october_adjustment)
                .otherwise(pl.col("UX CatchUp Commission"))
                .alias("UX CatchUp Commission")
            )
        )


    ctm_commission = (
        ctm_current_commission.join(
            other=ctm_previous_catchup_commission,
            left_on=["Emp ID", "Year-Mo"],
            right_on=["Emp ID", "Catch-Up Month"],
            how="left",
            suffix=" PriorYear",
        )
        .fill_null(0)
        .with_columns(
            pl.col("UX Initial Commission")
            .add(pl.col("UPG Initial Commission"))
            .add(pl.col("UX CatchUp Commission"))
            .add(pl.col("UPG CatchUp Commission"))
            .add(pl.col("UX CatchUp Commission PriorYear"))
            .add(pl.col("UPG CatchUp Commission PriorYear"))
            .alias("Total Commission")
        )
        .rename({"Emp ID": "TBMID"})
        .join(
            other=ctms_only.select(
                "RegionID", "RegionName", "TerritoryID", "TerritoryName", "TBM", "TBMID"
            ),
            left_on=["TBMID"],
            right_on=["TBMID"],
            how="inner",
        )
    )

    ctm_quarter_sale_count = (
        ctm_commission.with_columns(
            pl.col("Year-Mo").dt.offset_by("6mo").dt.quarter().alias("FYQuarterNum"),
        )
        .with_columns(
            pl.col("Year-Mo")
            .dt.year()
            .cast(str)
            .add("-Q")
            .add(pl.col("FYQuarterNum").cast(str))
            .alias("FYQuarter")
        )
        .group_by("TBMID", "FYQuarterNum", "FYQuarter")
        .agg(pl.sum("Count"))
    )

    data_period = parse_data_period(payout_month)
    ctm_sale_count_goal = ctm_sale_count_goal.filter(
        pl.col("DataPeriod").eq(data_period)
    ).drop("DataPeriod")

    ctm_current_quarter_achievement = (
        ctm_quarter_sale_count.join(
            other=ctm_sale_count_goal,
            left_on="FYQuarterNum",
            right_on="Quarter",
            how="left",
        )
        .with_columns(
            pl.when(pl.col("Count") >= pl.col("SaleCountGoal"))
            .then(pl.col("Payout"))
            .otherwise(0)
            .alias("QuarterAchievementPayout"),
        )
        .join(
            other=ctms_only.select(
                "RegionID", "RegionName", "TerritoryID", "TerritoryName", "TBM", "TBMID"
            ),
            left_on=["TBMID"],
            right_on=["TBMID"],
            how="inner",
        )
    )

    fy_semester = parse_fiscal_semester(payout_month)
    fy_quarter = parse_fiscal_quarter(payout_month)
    ctm_quarter_achievement_catchup = (
        ctm_current_quarter_achievement.with_columns(
            pl.col("FYQuarterNum").sub(1).floordiv(2).add(1).alias("FYSemesterNum"),
        )
        .filter(pl.col("FYSemesterNum").eq(fy_semester))
        .group_by("TBMID", "FYSemesterNum")
        .agg(
            pl.sum("SaleCountGoal").alias("Goal"),
            pl.sum("Count"),
            pl.col("Count")
            .filter(pl.col("FYQuarterNum").eq(fy_quarter - 1))
            .sum()
            .alias("PrevQuarterCount"),
            pl.col("SaleCountGoal")
            .filter(pl.col("FYQuarterNum").eq(fy_quarter - 1))
            .sum()
            .alias("PrevQuarterGoal"),
            pl.col("Payout")
            .filter(pl.col("FYQuarterNum").eq(fy_quarter - 1))
            .sum()
            .alias("PrevQuarterPayout"),
            pl.col("Count")
            .filter(pl.col("FYQuarterNum").eq(fy_quarter))
            .sum()
            .alias("QuarterCount"),
            pl.col("SaleCountGoal")
            .filter(pl.col("FYQuarterNum").eq(fy_quarter))
            .sum()
            .alias("QuarterGoal"),
            pl.col("Payout")
            .filter(pl.col("FYQuarterNum").eq(fy_quarter))
            .sum()
            .alias("QuarterPayout"),
        )
        .with_columns(
            pl.when(pl.col("Count") < pl.col("Goal"))
            .then(0)
            .otherwise(
                pl.col("PrevQuarterCount")
                .le(pl.col("PrevQuarterGoal"))
                .mul(pl.col("PrevQuarterPayout"))
                .add(
                    pl.col("QuarterCount")
                    .le(pl.col("QuarterGoal"))
                    .mul(pl.col("QuarterPayout"))
                )
            )
            .alias("QuarterAchievementCatchUp"),
            pl.lit(fy_quarter).alias("FYQuarterNum"),
        )
    )

    ctm_quarter_achievement = (
        ctm_current_quarter_achievement
        .join(
            other=ctm_quarter_achievement_catchup.select("TBMID", "FYQuarterNum", "QuarterAchievementCatchUp"),
            left_on=["TBMID", "FYQuarterNum"],
            right_on=["TBMID", "FYQuarterNum"],
            how="left",
        )
        .with_columns(pl.col("QuarterAchievementCatchUp").fill_null(0))
    )

    # select and order columns
    ctm_commission = ctm_commission.select(
        "RegionID",
        "RegionName",
        "TerritoryID",
        "TerritoryName",
        "TBM",
        "TBMID",
        "Year-Mo",
        "Merz Revenue",
        "UX Initial Revenue",
        "UX Initial Commission",
        "UPG Revenue",
        "UPG Initial Commission",
        "Catch-Up UX Revenue",
        "UX CatchUp Commission",
        "Catch-Up UPG Revenue",
        "UPG CatchUp Commission",
        "Count",
        pl.col("UX Initial Revenue")
            .add(pl.col("Catch-Up UX Revenue"))
            .add(pl.col("Catch-Up UX Revenue PriorYear"))
            .alias("UX IC Revenue"),
        pl.col("UPG Revenue")
            .add(pl.col("Catch-Up UPG Revenue"))
            .add(pl.col("Catch-Up UPG Revenue PriorYear"))
            .alias("UPG IC Revenue"),
        pl.col("UX Initial Commission").add(pl.col("UX CatchUp Commission")).alias("UX Commission"),
        pl.col("UPG Initial Commission").add(pl.col("UPG CatchUp Commission")).alias("UPG Commission"),
        "Catch-Up UX Revenue PriorYear",
        "UX CatchUp Commission PriorYear",
        "Catch-Up UPG Revenue PriorYear",
        "UPG CatchUp Commission PriorYear",
        "Total Commission",
    )

    # select and order columns
    ctm_quarter_achievement = ctm_quarter_achievement.select(
        "RegionID",
        "RegionName",
        "TerritoryID",
        "TerritoryName",
        "TBM",
        "TBMID",
        pl.col("FYQuarterNum").alias("Fiscal Quarter"),
        pl.col("Count").alias("Sale Count"),
        pl.col("SaleCountGoal").alias("Sale Count Goal"),
        pl.col("Payout").alias("Target Payout"),
        pl.col("QuarterAchievementPayout").alias("Quarter Achievement Payout"),
        pl.col("QuarterAchievementCatchUp").alias("Quarter Achievement CatchUp"),
    )

    return ctm_commission, ctm_quarter_achievement
