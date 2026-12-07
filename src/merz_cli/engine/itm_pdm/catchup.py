from datetime import date

import polars as pl

from .overrides import (
    ABIGAIL_LAMB_ID,
    CINTHYA_FLORES_TERRITORY,
    JOY_MCARTHUR_ID,
    JOY_MCARTHUR_TERRITORY,
    PEYTON_LECOMPTE_ID,
)
from .rollup import rollup_regions_to_areas, rollup_territories_to_regions
from .state import PipelineState


def calculate_catchup(state: PipelineState) -> pl.DataFrame:
    """Calculate Territory, Region, and Area cumulative draw catch-up payments."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm

    max_draw_month = date(state.roster_date.year, state.roster_date.month, 1)
    max_month = state.semester_month_num

    draw_payout = state.get("ValidDrawPayout")
    elig_draw = state.get("ValidEligDrawPayout")
    full_elig = state.get("ValidFullEligibility")
    roster = state.get("ValidReportRoster")
    transfers = state.get("ValidTransfer")
    loas = state.get("ValidLoa")

    # IntervalPay cumulative draws to date
    ip_period = state.source("IntervalPay").filter(
        pl.col("DataPeriod") == state.data_period
    )
    month_draws = ip_period.group_by("Month").agg(
        pl.col("Draw").cast(pl.Float64).min().alias("Draw")
    )
    to_date_draws = month_draws.filter(pl.col("Month") < max_month)
    cumulative_draw = float(to_date_draws["Draw"].sum() or 0.0)
    max_threshold_draw = float(month_draws["Draw"].max() or 0.0)

    # Map month -> draw for PotentialCatchUp computation
    draw_by_month: dict[int, float] = {
        int(m): float(d)
        for m, d in zip(to_date_draws["Month"].to_list(), to_date_draws["Draw"].to_list())
    }

    def _potential_catchup_for_start_month(period_start_month: int | None) -> float:
        sm = 0 if period_start_month is None else int(period_start_month)
        return float(sum(d for m, d in draw_by_month.items() if sm < m < max_month))

    # Roster joined with full eligibility
    elig_roster = full_elig.join(
        roster.select("EE ID", "DataDate", "TerritoryID", "RepType", "Hierarchy"),
        on=["EE ID", "DataDate"],
        how="inner",
    )

    # Vacant territories last paid draw month
    vacants_last_paid = (
        draw_payout.filter(
            (pl.col("DrawMonth") < max_draw_month)
            & (pl.col("Hierarchy") == h.territory)
            & pl.col("EE ID").str.contains("VACANT")
        )
        .group_by("TerritoryID", "EE ID")
        .agg(
            pl.when(pl.col("DrawPay") == 0)
            .then(pl.lit(date(1900, 1, 1)))
            .otherwise(pl.col("DrawMonth"))
            .max()
            .alias("LastPaidDrawMonth")
        )
    )

    active_transfers = transfers.filter(
        (pl.col("DataPeriod") == state.data_period)
        & (pl.col("Transfer Date") > state.semester_start)
    ).select("EE ID", pl.col("Transfer Date").alias("_TransferDate")).unique(
        subset=["EE ID"]
    )

    active_loas = loas.filter(
        (pl.col("DataPeriod") == state.data_period)
        & (pl.col("PeriodLOAEnd") > state.semester_start)
    ).select("EE ID", pl.col("PeriodLOAEnd").alias("_PeriodLOAEnd")).unique(
        subset=["EE ID"]
    )

    roster_start = (
        elig_roster.join(active_transfers, on="EE ID", how="left")
        .with_columns(
            pl.coalesce(pl.col("_TransferDate"), pl.col("HireDate")).alias("StartDate")
        )
        .join(
            vacants_last_paid.select("EE ID", "LastPaidDrawMonth"),
            on="EE ID",
            how="left",
        )
        .with_columns(
            pl.coalesce(pl.col("LastPaidDrawMonth"), pl.col("StartDate")).alias(
                "StartDate"
            )
        )
        .join(active_loas, on="EE ID", how="left")
        .with_columns(
            pl.when(
                (pl.lit(state.data_period) == "2026S2")
                & (pl.col("EE ID") == PEYTON_LECOMPTE_ID)
            )
            .then(pl.lit(date(2026, 7, 31)))
            .when(
                (pl.lit(state.data_period) == "2026S2")
                & (pl.col("EE ID") == ABIGAIL_LAMB_ID)
            )
            .then(pl.lit(date(2026, 6, 30)))
            .when(pl.col("_PeriodLOAEnd").is_not_null())
            .then(
                pl.when(
                    (pl.col("_PeriodLOAEnd") < max_draw_month)
                    | (pl.col("_PeriodLOAEnd").dt.month() == max_draw_month.month)
                )
                .then(pl.col("_PeriodLOAEnd"))
                .otherwise(pl.lit(max_draw_month))
            )
            .otherwise(pl.col("StartDate"))
            .alias("StartDate")
        )
        .with_columns(
            pl.col("StartDate")
            .dt.truncate("1mo")
            .fill_null(date(1900, 1, 1))
            .alias("StartMonth")
        )
        .with_columns(
            pl.max_horizontal(
                pl.lit(0),
                (
                    (pl.col("StartMonth").dt.year() - state.semester_start.year) * 12
                    + (pl.col("StartMonth").dt.month() - state.semester_start.month)
                    + 1
                ),
            ).alias("PeriodStartMonth")
        )
        .with_columns(
            pl.col("PeriodStartMonth")
            .map_elements(_potential_catchup_for_start_month, return_dtype=pl.Float64)
            .alias("_base_potential")
        )
        .with_columns(
            (
                pl.col("_base_potential")
                + pl.when(
                    (pl.col("EE ID") == JOY_MCARTHUR_ID)
                    & (pl.lit(state.data_period) == "2026S2")
                )
                .then(-3000.0)
                .otherwise(0.0)
            ).alias("PotentialCatchUp")
        )
    )

    # Prior paid draws & catch-ups from Paid table
    paid = (
        state.source("Paid")
        .filter(
            (pl.col("DataPeriod") == state.data_period)
            & (pl.col("PayDate") < max_draw_month)
        )
        .with_columns(
            pl.col("EE ID").cast(str),
            pl.min_horizontal(
                pl.col("Amount").cast(pl.Float64), pl.lit(max_threshold_draw)
            ).alias("_capped_amt"),
        )
    )

    paid_draws = (
        paid.filter(pl.col("PayType").str.contains("Draw"))
        .group_by("EE ID")
        .agg(pl.col("_capped_amt").sum().alias("PaidDraw"))
    )

    paid_catchups = (
        paid.filter(pl.col("PayType").str.contains("CatchUp"))
        .group_by("EE ID")
        .agg(pl.col("_capped_amt").sum().alias("PaidCatchUp"))
    )

    # Prior calculated draws
    prev_calc = (
        elig_draw.filter(pl.col("DrawMonth") < max_draw_month)
        .join(
            draw_payout.select("EE ID", "DrawMonth", "DrawPay"),
            on=["EE ID", "DrawMonth"],
            how="left",
        )
        .group_by("EE ID")
        .agg(
            pl.min_horizontal(pl.col("EligDrawPay"), pl.lit(max_threshold_draw))
            .sum()
            .alias("PrevDrawPay"),
            pl.min_horizontal(pl.col("DrawPay"), pl.lit(max_threshold_draw))
            .sum()
            .alias("LandPrevDrawPay"),
        )
    )

    potential_df = (
        roster_start.join(prev_calc, on="EE ID", how="left")
        .join(paid_draws, on="EE ID", how="left")
        .join(paid_catchups, on="EE ID", how="left")
        .with_columns(
            pl.col("PrevDrawPay").fill_null(0.0),
            pl.col("LandPrevDrawPay").fill_null(0.0),
            pl.col("PaidDraw").fill_null(0.0),
            pl.col("PaidCatchUp").fill_null(0.0),
        )
    )

    # Territory catch-up payouts on current draw month
    current_elig_draw = elig_draw.filter(pl.col("DrawMonth") == max_draw_month).join(
        draw_payout.select("EE ID", "DrawMonth", "DrawPay"),
        on=["EE ID", "DrawMonth"],
        how="left",
    )

    terr_catchups = (
        current_elig_draw.join(
            potential_df.select(
                "EE ID",
                "Hierarchy",
                pl.col("Eligibility").alias("_FullElig"),
                "PotentialCatchUp",
                "PrevDrawPay",
                "LandPrevDrawPay",
                "PaidDraw",
                "PaidCatchUp",
            ),
            on="EE ID",
            how="left",
            suffix="_p",
        )
        .filter(pl.col("Hierarchy_p") == h.territory)
        .with_columns(
            pl.lit(cumulative_draw).alias("CumulativeDraw"),
            pl.when((pl.col("_FullElig") < 1.0) & (pl.col("DrawPay") > 0))
            .then(
                pl.max_horizontal(
                    pl.lit(0.0),
                    pl.lit(cumulative_draw)
                    - pl.col("PaidDraw")
                    - pl.col("PaidCatchUp")
                    - pl.col("LandPrevDrawPay"),
                )
            )
            .when(pl.col("EligDrawPay") > 0)
            .then(
                pl.max_horizontal(
                    pl.lit(0.0),
                    pl.lit(cumulative_draw)
                    - pl.col("PaidDraw")
                    - pl.col("PaidCatchUp"),
                )
            )
            .when(pl.col("EE ID").str.contains("VACANT") & (pl.col("DrawPay") > 0))
            .then(
                pl.max_horizontal(
                    pl.lit(0.0),
                    pl.lit(cumulative_draw)
                    - pl.col("PaidDraw")
                    - pl.col("PaidCatchUp"),
                )
            )
            .otherwise(0.0)
            .alias("LandCatchUpPay"),
            pl.when(pl.col("EligDrawPay") > 0)
            .then(
                pl.max_horizontal(
                    pl.lit(0.0),
                    pl.col("PotentialCatchUp")
                    - pl.col("PaidDraw")
                    - pl.col("PaidCatchUp"),
                )
            )
            .otherwise(0.0)
            .alias("CatchUpPay"),
        )
        .select(
            "TerritoryID",
            "DrawMonth",
            "Attainment",
            "EligDrawPay",
            "EligBonusPay",
            "EligIntervalPay",
            "CumulativeDraw",
            "LandCatchUpPay",
            "CatchUpPay",
        )
    )

    # Apply 2026S2 region rollup overrides before rolling up to Region
    terr_for_region = terr_catchups.with_columns(
        pl.when(
            (pl.lit(state.data_period) == "2026S2")
            & (pl.col("TerritoryID") == JOY_MCARTHUR_TERRITORY)
            & (pl.col("DrawMonth") == date(2026, 8, 1))
        )
        .then(pl.max_horizontal(pl.lit(0.0), pl.col("LandCatchUpPay") - 3000.0))
        .otherwise(pl.col("LandCatchUpPay"))
        .alias("LandCatchUpPay"),
        pl.when(
            (pl.lit(state.data_period) == "2026S2")
            & (pl.col("TerritoryID") == CINTHYA_FLORES_TERRITORY)
            & (pl.col("DrawMonth") == date(2026, 9, 1))
        )
        .then(pl.col("LandCatchUpPay"))
        .otherwise(pl.col("CatchUpPay"))
        .alias("CatchUpPay"),
    )

    region_catchups = (
        rollup_territories_to_regions(
            terr_for_region,
            group_by=["DrawMonth"],
            sum_cols=[],
            avg_mult_cols=[
                "EligDrawPay",
                "EligBonusPay",
                "LandCatchUpPay",
                "CatchUpPay",
            ],
            region_multiplier=cfg.region_pay_multiplier,
            shared_territories=(),
        )
        .with_columns(
            pl.lit(None).cast(pl.Float64).alias("Attainment"),
            (pl.col("EligDrawPay") + pl.col("EligBonusPay")).alias("EligIntervalPay"),
            pl.lit(None).cast(pl.Float64).alias("CumulativeDraw"),
        )
        .select(
            "TerritoryID",
            "DrawMonth",
            "Attainment",
            "EligDrawPay",
            "EligBonusPay",
            "EligIntervalPay",
            "CumulativeDraw",
            "LandCatchUpPay",
            "CatchUpPay",
        )
    )

    area_catchups = (
        rollup_regions_to_areas(
            region_catchups,
            rd_to_ad=state.source("RDtoAD"),
            data_period=state.data_period,
            group_by=["DrawMonth"],
            sum_cols=[],
            avg_fixed_cols=[
                "EligDrawPay",
                "EligBonusPay",
                "LandCatchUpPay",
                "CatchUpPay",
            ],
            fixed_divisors=cfg.area_fixed_divisors,
            round_fixed=None,
        )
        .with_columns(
            pl.lit(None).cast(pl.Float64).alias("Attainment"),
            (pl.col("EligDrawPay") + pl.col("EligBonusPay")).alias("EligIntervalPay"),
            pl.lit(None).cast(pl.Float64).alias("CumulativeDraw"),
        )
        .select(
            "TerritoryID",
            "DrawMonth",
            "Attainment",
            "EligDrawPay",
            "EligBonusPay",
            "EligIntervalPay",
            "CumulativeDraw",
            "LandCatchUpPay",
            "CatchUpPay",
        )
    )

    combined = pl.concat(
        [terr_catchups.unique(), region_catchups, area_catchups], how="vertical"
    )

    catchup_payout = (
        combined.join(
            roster_start.select(
                "TerritoryID", "Hierarchy", "RepType", "EE ID", "Eligibility"
            ),
            on="TerritoryID",
            how="left",
        )
        .with_columns(
            pl.when(pl.col("Hierarchy") == h.territory)
            .then(pl.col("Eligibility"))
            .when(pl.col("Eligibility") < 1.0)
            .then(0.0)
            .otherwise(1.0)
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(pl.col("Hierarchy") < h.territory)
            .then(pl.col("CatchUpPay") * pl.col("Eligibility"))
            .otherwise(pl.col("CatchUpPay"))
            .alias("CatchUpPay"),
            pl.lit(state.data_period).alias("DataPeriod"),
            pl.lit(state.sales_date).alias("DataDate"),
            pl.lit(state.roster_date).alias("RosterDataDate"),
            pl.lit(state.adjustments_date).alias("AdjustmentsDataDate"),
        )
        .select(
            "DataPeriod",
            "DataDate",
            "RosterDataDate",
            "AdjustmentsDataDate",
            "TerritoryID",
            "Hierarchy",
            "RepType",
            "EE ID",
            "DrawMonth",
            "Attainment",
            "Eligibility",
            "EligDrawPay",
            "LandCatchUpPay",
            "CatchUpPay",
        )
    )

    return state.register("ValidCatchUpPayout", catchup_payout)
