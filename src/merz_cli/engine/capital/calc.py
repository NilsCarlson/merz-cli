from datetime import date

import polars as pl

from .css import calculate_css
from .ctm import calculate_ctm
from .rd import calculate_rd


def calculate_payouts(
    roster: pl.DataFrame,
    current_data: pl.DataFrame,
    previous_data: pl.DataFrame,
    css_to_ctm: pl.DataFrame,
    payout_month: date,
    ctm_sale_count_goal: pl.DataFrame,
    rd_sale_count_goal: pl.DataFrame,
    rd_multiplier: float,
    css_multiplier: float,
    css_quarter_achievement_payout: float,
):
    roster = roster.filter(pl.col("BusinessUnit").eq("Capital"))

    current_data_commission = (
        current_data.with_columns(
            pl.col("Year-Mo").alias("Year-Mo Str"),
            pl.col("Catch-Up Month").alias("Catch-Up Month Str"),
        )
        .with_columns(
            pl.col("Year-Mo").str.to_date("%Y-%m"),
            pl.col("Catch-Up Month").str.to_date("%Y-%m"),
        )
        .with_columns(pl.lit(payout_month).alias("PayoutMonth"))
        .filter(
            pl.col("Year-Mo").le(pl.col("PayoutMonth"))
            & pl.col("Year-Mo").is_not_null()
        )
        .with_columns(
            pl.col("UX Initial Revenue")
            .mul(pl.col("Rate"))
            .alias("UX Initial Commission"),
            pl.col("UPG Revenue")
            .mul(pl.col("Rate"))
            .alias("UPG Initial Commission"),
            pl.col("UX Catch-Up Revenue")
            .mul(pl.col("Rate"))
            .alias("UX CatchUp Commission"),
            pl.col("Catch-Up UPG Revenue")
            .mul(pl.col("Rate"))
            .alias("UPG CatchUp Commission"),
        )
    )

    previous_data_commission = (
        previous_data.with_columns(
            pl.col("Year-Mo").alias("Year-Mo Str"),
            pl.col("Catch-Up Month").alias("Catch-Up Month Str"),
        )
        .with_columns(
            pl.col("Year-Mo").str.to_date("%Y-%m"),
            pl.col("Catch-Up Month").str.to_date("%Y-%m"),
        )
        .with_columns(pl.lit(payout_month).alias("PayoutMonth"))
        .filter(pl.col("Year-Mo").le(pl.col("PayoutMonth")))
        .with_columns(
            pl.col("Catch-Up UX Revenue")
            .mul(pl.col("Rate"))
            .alias("UX CatchUp Commission"),
            pl.col("Catch-Up UPG Revenue")
            .mul(pl.col("Rate"))
            .alias("UPG CatchUp Commission"),
        )
    )

    ctm_commission, ctm_quarter_achievement = calculate_ctm(
        payout_month=payout_month,
        roster=roster,
        current_data_commission=current_data_commission,
        previous_data_commission=previous_data_commission,
        ctm_sale_count_goal=ctm_sale_count_goal,
    )

    rd_commission, rd_quarter_achievement = calculate_rd(
        payout_month=payout_month,
        ctm_commission=ctm_commission,
        ctm_quarter_achievement=ctm_quarter_achievement,
        rd_sale_count_goal=rd_sale_count_goal,
        rd_multiplier=rd_multiplier,
    )

    css_commission, css_quarter_achievement = calculate_css(
        payout_month=payout_month,
        css_to_ctm=css_to_ctm,
        ctm_commission=ctm_commission,
        ctm_quarter_achievement=ctm_quarter_achievement,
        css_multiplier=css_multiplier,
        css_quarter_achievement_payout=css_quarter_achievement_payout,
    )

    return {
        "CTM_Commission": ctm_commission,
        "CTM_Quarter_Achievement": ctm_quarter_achievement,
        "RD_Commission": rd_commission,
        "RD_Quarter_Achievement": rd_quarter_achievement,
        "CSS_Commission": css_commission,
        "CSS_Quarter_Achievement": css_quarter_achievement,
    }
