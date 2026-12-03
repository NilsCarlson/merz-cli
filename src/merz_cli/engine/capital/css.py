from datetime import date

import polars as pl

from merz_cli.utils import (
    parse_fiscal_quarter,
    parse_fiscal_semester,
)


# use the ctm payouts already calculated to calculate the rds payouts
# calculate quarter achievement and semester makeup 
def calculate_css(
    payout_month: date,
    css_to_ctm: pl.DataFrame,
    ctm_commission: pl.DataFrame,
    ctm_quarter_achievement: pl.DataFrame,
    # css_sale_count_goal: pl.DataFrame, # use ctm rollups instead
    css_multiplier: float,
    css_quarter_achievement_payout: float,
):
    css_commission = (
        ctm_commission
        .join(
            other=css_to_ctm.select(
                pl.col("TBMID_CTM").cast(int),
                pl.col("TBMID").cast(int),
                pl.col("TerritoryID").alias("TerritoryID_CSS"),
            ),
            left_on="TBMID",
            right_on="TBMID_CTM",
            how="inner",
            suffix="_CSS",
        )
        .group_by("TerritoryID_CSS", "Year-Mo")
        .agg(
            # get count of territories, mainly as a check
            pl.col("TerritoryID").unique().count().alias("CTM Count"),

            # get total revenues details, for a check and reports
            pl.sum("Merz Revenue"),
            pl.sum("UX Initial Revenue"),
            pl.sum("UPG Revenue"),
            pl.sum("Catch-Up UX Revenue"),
            pl.sum("Catch-Up UPG Revenue"),
            pl.sum("UX IC Revenue"),
            pl.sum("UPG IC Revenue"),
            pl.sum("Catch-Up UX Revenue PriorYear"),
            pl.sum("Catch-Up UPG Revenue PriorYear"),

            # calculate total commisisons as a check and for reports
            pl.sum("UX Initial Commission").alias("UX Initial Commission Total"),
            pl.sum("UPG Initial Commission").alias("UPG Initial Commission Total"),
            pl.sum("UX CatchUp Commission").alias("UX CatchUp Commission Total"),
            pl.sum("UPG CatchUp Commission").alias("UPG CatchUp Commission Total"),
            pl.sum("UX Commission").alias("UX Commission Total"),
            pl.sum("UPG Commission").alias("UPG Commission Total"),
            pl.sum("UX CatchUp Commission PriorYear").alias("UX CatchUp Commission PriorYear Total"),
            pl.sum("UPG CatchUp Commission PriorYear").alias("UPG CatchUp Commission PriorYear Total"),

            # calculate commissions, ctm average * multi
            pl.mean("UX Initial Commission").mul(css_multiplier).alias("UX Initial Commission"),
            pl.mean("UPG Initial Commission").mul(css_multiplier).alias("UPG Initial Commission"),
            pl.mean("UX CatchUp Commission").mul(css_multiplier).alias("UX CatchUp Commission"),
            pl.mean("UPG CatchUp Commission").mul(css_multiplier).alias("UPG CatchUp Commission"),
            pl.mean("UX CatchUp Commission PriorYear").mul(css_multiplier).alias("UX CatchUp Commission PriorYear"),
            pl.mean("UPG CatchUp Commission PriorYear").mul(css_multiplier).alias("UPG CatchUp Commission PriorYear"),
        )
        .with_columns(
            # calculate UX Commisison
            pl.col("UX Initial Commission")
                .add(pl.col("UX CatchUp Commission"))
                .add(pl.col("UX CatchUp Commission PriorYear"))
                .alias("UX Commission"),
            # calcualte UPG Commisison
            pl.col("UPG Initial Commission")
                .add(pl.col("UPG CatchUp Commission"))
                .add(pl.col("UPG CatchUp Commission PriorYear"))
                .alias("UPG Commission"),
            # add them all together for total commission
            pl.col("UX Initial Commission")
            .add(pl.col("UPG Initial Commission"))
            .add(pl.col("UX CatchUp Commission"))
            .add(pl.col("UPG CatchUp Commission"))
            .add(pl.col("UX CatchUp Commission PriorYear"))
            .add(pl.col("UPG CatchUp Commission PriorYear"))
            .alias("Commission Total"),
        )
    )

    # get data period to filter goal df
    css_current_quarter_achievement = (
        ctm_quarter_achievement
        # join css territory and rep info to ctms
        .join(
            other=css_to_ctm.select(
                pl.col("TBMID_CTM").cast(int),
                pl.col("TBMID").cast(int),
                pl.col("TerritoryID").alias("TerritoryID_CSS"),
            ),
            left_on="TBMID",
            right_on="TBMID_CTM",
            how="inner",
            suffix="_CSS",
        )
        # aggregate to the quarter level for quarter goal achievement
        .group_by("TerritoryID_CSS", "TBMID_CSS", "Fiscal Quarter")
        # sum sale count
        .agg(
            pl.sum("Sale Count"),
            pl.sum("Sale Count Goal"),
        )
        .with_columns(
            # they dont or do get the pay, above goal
            pl.lit(css_quarter_achievement_payout)
            .mul(pl.col("Sale Count") >= pl.col("Sale Count Goal"))
            .alias("Quarter Achievement Payout")
        )
    )

    fy_semester = parse_fiscal_semester(payout_month)
    fy_quarter = parse_fiscal_quarter(payout_month)
    css_quarter_achievement_catchup = (
        css_current_quarter_achievement
        .with_columns(
            # calculate semester number
            pl.col("Fiscal Quarter").sub(1).floordiv(2).add(1).alias("FYSemesterNum")
        )
        .filter(pl.col("FYSemesterNum").eq(fy_semester))
        .filter(pl.col("FYSemesterNum").eq(fy_semester))
        .group_by("TerritoryID_CSS", "TBMID_CSS", "FYSemesterNum")
        .agg(
            pl.sum("Sale Count Goal"),
            pl.sum("Sale Count"),
            pl.col("Sale Count")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter - 1))
            .sum()
            .alias("PrevQuarterCount"),
            pl.col("Sale Count Goal")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter - 1))
            .sum()
            .alias("PrevQuarterGoal"),
            pl.lit(css_quarter_achievement_payout)
            .alias("PrevQuarterPayout"),
            pl.col("Sale Count")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter))
            .sum()
            .alias("QuarterCount"),
            pl.col("Sale Count Goal")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter))
            .sum()
            .alias("QuarterGoal"),
            pl.lit(css_quarter_achievement_payout)
            .alias("QuarterPayout"),
        )
        .with_columns(
            pl.when(pl.col("Sale Count") < pl.col("Sale Count Goal"))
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
            pl.lit(fy_quarter).alias("Fiscal Quarter"),
        )
    )

    css_quarter_achievement = (
        css_current_quarter_achievement
        .join(
            other=css_quarter_achievement_catchup.select("TerritoryID_CSS", "Fiscal Quarter", "QuarterAchievementCatchUp"),
            left_on=["TerritoryID_CSS", "Fiscal Quarter"],
            right_on=["TerritoryID_CSS", "Fiscal Quarter"],
            how="left",
        )
        .with_columns(pl.col("QuarterAchievementCatchUp").fill_null(0))
    )

    # get css information
    css_reps = (
        css_to_ctm
        .select("TerritoryID", "TerritoryName", "TBM", pl.col("TBMID").cast(int))
        .unique()
        .rename({
            "TerritoryID": "TerritoryID_CSS",
            "TerritoryName": "TerritoryName_CSS",
            "TBM": "TBM_CSS",
            "TBMID": "TBMID_CSS",
        })
    )

    # join roster to get CSS names and IDs
    css_commission = css_reps.join(
        other=css_commission,
        left_on="TerritoryID_CSS",
        right_on="TerritoryID_CSS",
        how="inner",
    )

    # join roster to get CSS names and IDs
    css_quarter_achievement = css_reps.join(
        other=css_quarter_achievement.rename({
            "QuarterAchievementCatchUp": "Quarter Achievement CatchUp",
        }).drop("TBMID_CSS"),
        left_on="TerritoryID_CSS",
        right_on="TerritoryID_CSS",
        how="inner",
    )

    return css_commission, css_quarter_achievement
