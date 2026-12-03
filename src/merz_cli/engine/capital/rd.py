from datetime import date

import polars as pl

from merz_cli.utils import (
    parse_data_period,
    parse_fiscal_quarter,
    parse_fiscal_semester,
)


# use the ctm payouts already calculated to calculate the rds payouts
# calculate quarter achievement and semester makeup 
def calculate_rd(
    payout_month: date,
    ctm_commission: pl.DataFrame,
    ctm_quarter_achievement: pl.DataFrame,
    rd_sale_count_goal: pl.DataFrame,
    rd_multiplier: float,
):
    rd_commission = (
        ctm_commission
        .group_by("RegionID", "RegionName", "Year-Mo")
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
            pl.mean("UX Initial Commission").mul(rd_multiplier).alias("UX Initial Commission"),
            pl.mean("UPG Initial Commission").mul(rd_multiplier).alias("UPG Initial Commission"),
            pl.mean("UX CatchUp Commission").mul(rd_multiplier).alias("UX CatchUp Commission"),
            pl.mean("UPG CatchUp Commission").mul(rd_multiplier).alias("UPG CatchUp Commission"),
            pl.mean("UX CatchUp Commission PriorYear").mul(rd_multiplier).alias("UX CatchUp Commission PriorYear"),
            pl.mean("UPG CatchUp Commission PriorYear").mul(rd_multiplier).alias("UPG CatchUp Commission PriorYear"),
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
    data_period = parse_data_period(payout_month)
    rd_current_quarter_achievement = (
        ctm_quarter_achievement
        # aggregate to the quarter level for quarter goal achievement
        .group_by("RegionID", "RegionName", "Fiscal Quarter")
        # sum sale count
        .agg(pl.sum("Sale Count"))
        # join goals on quarter number
        .join(
            other=rd_sale_count_goal.filter(pl.col("DataPeriod") == data_period),
            left_on="Fiscal Quarter",
            right_on="Quarter",
        )
        .drop("DataPeriod") # no need for this
        .with_columns(
            # they dont or do get the pay, above goal
            pl.col("Payout")
            .mul(pl.col("Sale Count") >= pl.col("SaleCountGoal"))
            .alias("Quarter Achievement Payout")
        )
    )

    fy_semester = parse_fiscal_semester(payout_month)
    fy_quarter = parse_fiscal_quarter(payout_month)
    rd_quarter_achievement_catchup = (
        rd_current_quarter_achievement
        .with_columns(
            # calculate semester number
            pl.col("Fiscal Quarter").sub(1).floordiv(2).add(1).alias("FYSemesterNum")
        )
        .filter(pl.col("FYSemesterNum").eq(fy_semester))
        .group_by("RegionID", "FYSemesterNum")
        .agg(
            pl.sum("SaleCountGoal").alias("Goal"),
            pl.sum("Sale Count"),
            pl.col("Sale Count")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter - 1))
            .sum()
            .alias("PrevQuarterCount"),
            pl.col("SaleCountGoal")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter - 1))
            .sum()
            .alias("PrevQuarterGoal"),
            pl.col("Payout")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter - 1))
            .sum()
            .alias("PrevQuarterPayout"),
            pl.col("Sale Count")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter))
            .sum()
            .alias("QuarterCount"),
            pl.col("SaleCountGoal")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter))
            .sum()
            .alias("QuarterGoal"),
            pl.col("Payout")
            .filter(pl.col("Fiscal Quarter").eq(fy_quarter))
            .sum()
            .alias("QuarterPayout"),
        )
        .with_columns(
            pl.when(pl.col("Sale Count") < pl.col("Goal"))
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

    rd_quarter_achievement = (
        rd_current_quarter_achievement
        .join(
            other=rd_quarter_achievement_catchup.select("RegionID", "Fiscal Quarter", "QuarterAchievementCatchUp"),
            left_on=["RegionID", "Fiscal Quarter"],
            right_on=["RegionID", "Fiscal Quarter"],
            how="left",
        )
        .with_columns(pl.col("QuarterAchievementCatchUp").fill_null(0))
    )

    # TODO: use roster to join RBM name and RBMID
    # select and order commission columns
    # rd_commission = rd_commission.select(
    #     "RegionID",
    #     "RegionName",
    #     "RBM",
    #     "RBMID",
    #     "Year-Mo",
    #     "Count",
    #     "Merz Revenue",
    #     "UX Initial Revenue",
    #     "UPG Revenue",
    #     "Catch-Up UX Revenue",
    #     "Catch-Up UPG Revenue",
    #     "UX IC Revenue",
    #     "UPG IC Revenue",
    #     "Catch-Up UX Revenue PriorYear",
    #     "Catch-Up UPG Revenue PriorYear",
    # )

    # TODO: join roster for RBM name and RBMID
    rd_quarter_achievement = rd_quarter_achievement.rename({
        "SaleCountGoal": "Sale Count Goal",
        "Payout": "Target Payout",
        "QuarterAchievementCatchUp": "Quarter Achievement CatchUp",
    })

    return rd_commission, rd_quarter_achievement
