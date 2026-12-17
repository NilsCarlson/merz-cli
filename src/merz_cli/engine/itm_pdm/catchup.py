"""Catch-Up Clause payout calculation (TM, RD, AD).

Implements `mz-data-process/valid-process/CATCHUP_CALCULATION_SPEC.md`
(`dbo.ProcessValidCatchUpClause` in `valid_catchup_sp.sql`):
  1. No Month 6 catch-up (`LandCatchUpPay = 0` and `CatchUpPay = 0` when `max_month >= 6`).
  2. Monthly base draw schedule uses `MIN(Draw)` from `IntervalPay` (M1-M5 only).
  3. Territory `LandCatchUpPay` is rep-agnostic, derived purely from `ValidDrawPayout`
     (all prior months since the territory's last threshold hit).
  4. TM `CatchUpPay` uses month-by-month eligibility from `ValidEligDrawPayout` +
     transfer cutoff, subtracting prior `Paid` draws (capped per month at `BaseDraw`)
     and `Paid` catch-ups, with fallback to `ValidEligDrawPayout` for prior months
     not yet archived in `Paid`.
  5. RD and AD `LandCatchUpPay` roll up strictly from Territory `LandCatchUpPay`
     (agnostic to child eligibility). RD and AD `CatchUpPay` weight each territory's
     rep-agnostic missed months by the manager's own per-month eligibility (`0` on
     LOA/pre-hire/pre-transfer, prorated on mid-month hire, `0` total if inactive,
     vacant, or terminated in `max_draw_month`).
"""

from datetime import date

import polars as pl

from .overrides import is_excluded_catchup_month
from .rollup import area_avg_expr, map_regions_to_areas, territory_to_region_id
from .state import PipelineState

_SENTINEL_DATE = date(1900, 1, 1)


def _monthly_base_draw(state: PipelineState) -> pl.DataFrame:
    """Build M1-M5 monthly base draw schedule (`MIN(Draw)` per month)."""
    return (
        state.source("IntervalPay")
        .filter((pl.col("DataPeriod") == state.data_period) & (pl.col("Month") < 6))
        .group_by("Month")
        .agg(pl.col("Draw").cast(pl.Float64).min().alias("BaseDraw"))
        .with_columns(
            pl.date(
                state.semester_start.year,
                state.semester_start.month + pl.col("Month") - 1,
                1,
            ).alias("DrawMonth")
        )
        .select("Month", "DrawMonth", "BaseDraw")
    )


def _transfer_cutoff(state: PipelineState) -> pl.DataFrame:
    """Compute per-rep transfer eligible start month into their current territory."""
    transfers = state.get("ValidTransfer").filter(
        (pl.col("DataPeriod") == state.data_period)
        & (pl.col("Transfer Date") > state.semester_start)
    )
    if transfers.height == 0:
        return pl.DataFrame(
            schema={
                "EE ID": pl.String,
                "TerritoryID": pl.String,
                "TransferEligibleStartMonth": pl.Date,
            }
        )

    return (
        transfers.with_columns(
            pl.col("EE ID").cast(pl.String),
            pl.col("NewTerritoryID").alias("TerritoryID"),
            pl.when(pl.col("Transfer Date").dt.day() == 1)
            .then(pl.col("Transfer Date"))
            .otherwise(pl.col("Transfer Date").dt.month_end() + pl.duration(days=1))
            .alias("_elig_start"),
        )
        .group_by("EE ID", "TerritoryID")
        .agg(pl.col("_elig_start").max().alias("TransferEligibleStartMonth"))
    )


def _territory_land_missed_months(
    draw_payout: pl.DataFrame,
    monthly_base: pl.DataFrame,
    territory_hierarchy: int,
    max_draw_month: date,
    max_month: int,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Compute rep-agnostic territory prior hit, missed months, and LandCatchUpPay."""
    terr_draws = draw_payout.filter(pl.col("Hierarchy") == territory_hierarchy)

    curr_terr = terr_draws.filter(pl.col("DrawMonth") == max_draw_month).select(
        "TerritoryID",
        "EE ID",
        pl.col("DrawPay").cast(pl.Float64).alias("CurrentDrawPay"),
    )

    prev_hits = (
        terr_draws.filter(
            (pl.col("DrawMonth") < max_draw_month) & (pl.col("DrawPay") > 0)
        )
        .group_by("TerritoryID", "EE ID")
        .agg(pl.col("DrawMonth").max().alias("LastPriorHitMonth"))
    )

    prior_hit = curr_terr.join(
        prev_hits, on=["TerritoryID", "EE ID"], how="left"
    ).with_columns(pl.col("LastPriorHitMonth").fill_null(_SENTINEL_DATE))

    if max_month < 6:
        missed_months = (
            prior_hit.filter(pl.col("CurrentDrawPay") > 0)
            .join(monthly_base.select("DrawMonth", "BaseDraw"), how="cross")
            .filter(
                (pl.col("DrawMonth") < max_draw_month)
                & (pl.col("DrawMonth") > pl.col("LastPriorHitMonth"))
            )
            .select(
                "TerritoryID",
                "EE ID",
                pl.col("DrawMonth").alias("MissedMonth"),
                "BaseDraw",
            )
        )
    else:
        missed_months = pl.DataFrame(
            schema={
                "TerritoryID": pl.String,
                "EE ID": pl.String,
                "MissedMonth": pl.Date,
                "BaseDraw": pl.Float64,
            }
        )

    land_catchup = (
        prior_hit.select("TerritoryID", "EE ID")
        .join(
            missed_months.group_by("TerritoryID", "EE ID").agg(
                pl.col("BaseDraw").sum().alias("LandCatchUpPay")
            ),
            on=["TerritoryID", "EE ID"],
            how="left",
        )
        .with_columns(pl.col("LandCatchUpPay").fill_null(0.0))
    )

    return prior_hit, missed_months, land_catchup


def _territory_manager_catchup(
    state: PipelineState,
    elig_draw: pl.DataFrame,
    monthly_base: pl.DataFrame,
    transfer_cutoff: pl.DataFrame,
    land_catchup: pl.DataFrame,
    territory_hierarchy: int,
    max_draw_month: date,
    max_month: int,
) -> pl.DataFrame:
    """Compute TM (Hierarchy = 6) LandCatchUpPay and CatchUpPay."""
    paid_period = (
        state.source("Paid")
        .filter(
            (pl.col("DataPeriod") == state.data_period)
            & (pl.col("PayDate") < max_draw_month)
        )
        .with_columns(
            pl.col("EE ID").cast(pl.String),
            pl.col("Amount").cast(pl.Float64),
        )
    )

    archived_paid_months = (
        paid_period.filter(pl.col("PayType").str.contains("Draw"))
        .select(pl.col("PayDate").alias("DrawMonth"))
        .unique()
    )

    tm_elig_prior = elig_draw.filter(
        (pl.col("Hierarchy") == territory_hierarchy)
        & (pl.col("DrawMonth") < max_draw_month)
    ).join(transfer_cutoff, on=["EE ID", "TerritoryID"], how="left")

    excluded_month = is_excluded_catchup_month(state.data_period)

    # Prior months not yet archived in Paid where TM earned a draw satisfy that month and earlier
    tm_lag_cutoff = (
        tm_elig_prior.filter(
            (pl.col("EligDrawPay") > 0)
            & (
                pl.col("DrawMonth")
                >= pl.col("TransferEligibleStartMonth").fill_null(state.semester_start)
            )
            & ~excluded_month
        )
        .join(archived_paid_months, on="DrawMonth", how="anti")
        .group_by("TerritoryID", "EE ID")
        .agg(pl.col("DrawMonth").max().alias("LagCutoffMonth"))
    )

    tm_potential = (
        tm_elig_prior.filter((pl.col("Eligibility") == 1.0) & ~excluded_month)
        .join(monthly_base.select("DrawMonth", "BaseDraw"), on="DrawMonth", how="inner")
        .join(tm_lag_cutoff, on=["TerritoryID", "EE ID"], how="left")
        .filter(
            (
                pl.col("DrawMonth")
                >= pl.col("TransferEligibleStartMonth").fill_null(state.semester_start)
            )
            & (pl.col("DrawMonth") > pl.col("LagCutoffMonth").fill_null(_SENTINEL_DATE))
        )
        .group_by("TerritoryID", "EE ID")
        .agg(pl.col("BaseDraw").sum().alias("PotentialCatchUp"))
    )

    # Cap Paid draws per PayDate at that month's BaseDraw; Paid catch-ups are uncapped
    paid_by_month = (
        paid_period.filter(
            pl.col("PayType").str.contains("Draw")
            | pl.col("PayType").str.contains("CatchUp")
        )
        .join(
            monthly_base.select("DrawMonth", "BaseDraw"),
            left_on="PayDate",
            right_on="DrawMonth",
            how="left",
        )
        .group_by("EE ID", "PayDate", "BaseDraw")
        .agg(
            pl.when(pl.col("PayType").str.contains("Draw"))
            .then(pl.col("Amount"))
            .otherwise(0.0)
            .sum()
            .alias("_raw_draw"),
            pl.when(pl.col("PayType").str.contains("CatchUp"))
            .then(pl.col("Amount"))
            .otherwise(0.0)
            .sum()
            .alias("PaidCatchUp"),
        )
        .with_columns(
            pl.min_horizontal(
                pl.col("_raw_draw"),
                pl.coalesce(pl.col("BaseDraw"), pl.col("_raw_draw")),
            ).alias("PaidDrawCapped")
        )
        .select("EE ID", "PayDate", "PaidDrawCapped", "PaidCatchUp")
    )

    tm_curr = elig_draw.filter(
        (pl.col("Hierarchy") == territory_hierarchy)
        & (pl.col("DrawMonth") == max_draw_month)
    )

    tm_prior_paid = (
        tm_curr.select("TerritoryID", "EE ID")
        .join(transfer_cutoff, on=["EE ID", "TerritoryID"], how="left")
        .join(tm_lag_cutoff, on=["TerritoryID", "EE ID"], how="left")
        .join(paid_by_month, on="EE ID", how="inner")
        .filter(
            (
                pl.col("PayDate")
                >= pl.col("TransferEligibleStartMonth").fill_null(state.semester_start)
            )
            & (pl.col("PayDate") > pl.col("LagCutoffMonth").fill_null(_SENTINEL_DATE))
        )
        .group_by("TerritoryID", "EE ID")
        .agg((pl.col("PaidDrawCapped") + pl.col("PaidCatchUp")).sum().alias("PriorPaid"))
    )

    return (
        tm_curr.select("TerritoryID", "EE ID", "EligDrawPay")
        .join(land_catchup, on=["TerritoryID", "EE ID"], how="left")
        .join(tm_potential, on=["TerritoryID", "EE ID"], how="left")
        .join(tm_prior_paid, on=["TerritoryID", "EE ID"], how="left")
        .with_columns(
            pl.col("LandCatchUpPay").fill_null(0.0),
            pl.when(pl.lit(max_month < 6) & (pl.col("EligDrawPay") > 0))
            .then(
                pl.max_horizontal(
                    pl.lit(0.0),
                    pl.col("PotentialCatchUp").fill_null(0.0)
                    - pl.col("PriorPaid").fill_null(0.0),
                )
            )
            .otherwise(0.0)
            .alias("CatchUpPay"),
        )
        .select("TerritoryID", "EE ID", "LandCatchUpPay", "CatchUpPay")
    )


def _manager_status(
    state: PipelineState,
    elig_draw: pl.DataFrame,
    transfer_cutoff: pl.DataFrame,
    territory_hierarchy: int,
    max_draw_month: date,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Compute per-month effective eligibility and current-month active status for RD & AD."""
    mgr_elig = (
        elig_draw.filter(pl.col("Hierarchy") < territory_hierarchy)
        .join(transfer_cutoff, on=["EE ID", "TerritoryID"], how="left")
        .with_columns(
            pl.when(pl.col("EE ID").str.contains("VACANT"))
            .then(0.0)
            .when(
                pl.col("DrawMonth")
                < pl.col("TransferEligibleStartMonth").fill_null(state.semester_start)
            )
            .then(0.0)
            .otherwise(pl.col("Eligibility").cast(pl.Float64).fill_null(0.0))
            .alias("EffectiveElig")
        )
        .select("TerritoryID", "EE ID", "Hierarchy", "DrawMonth", "EffectiveElig")
    )

    terms = state.source("Terminations").with_columns(pl.col("EmpID").cast(pl.String))
    if "DataPeriod" in terms.columns:
        terms = terms.filter(pl.col("DataPeriod") == state.data_period)
    termed_after_month = (
        terms.filter(pl.col("Term Date") > max_draw_month)
        .select(pl.col("EmpID").alias("EE ID"), pl.lit(True).alias("_is_termed"))
        .unique(subset=["EE ID"])
    )

    mgr_active = (
        elig_draw.filter(
            (pl.col("Hierarchy") < territory_hierarchy)
            & (pl.col("DrawMonth") == max_draw_month)
        )
        .join(termed_after_month, on="EE ID", how="left")
        .with_columns(
            (
                ~pl.col("EE ID").str.contains("VACANT")
                & (pl.col("Eligibility").cast(pl.Float64).fill_null(0.0) > 0.0)
                & ~pl.col("_is_termed").fill_null(False)
            ).alias("IsActiveCurrentMonth")
        )
        .select("TerritoryID", "EE ID", "Hierarchy", "IsActiveCurrentMonth")
    )

    return mgr_elig, mgr_active


def calculate_catchup(state: PipelineState) -> pl.DataFrame:
    """Calculate Territory, Region, and Area cumulative draw catch-up payments."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm

    max_draw_month = date(state.roster_date.year, state.roster_date.month, 1)
    max_month = state.semester_month_num

    draw_payout = state.get("ValidDrawPayout")
    elig_draw = state.get("ValidEligDrawPayout")

    # 1. Monthly base draw schedule (M1-M5 only)
    monthly_base = _monthly_base_draw(state)

    # 2. Per-rep transfer cutoff
    transfer_cutoff = _transfer_cutoff(state)

    # 3. Rep-agnostic territory missed months & LandCatchUpPay
    prior_hit, missed_months, land_catchup = _territory_land_missed_months(
        draw_payout=draw_payout,
        monthly_base=monthly_base,
        territory_hierarchy=h.territory,
        max_draw_month=max_draw_month,
        max_month=max_month,
    )

    # 4. Territory Manager (Hierarchy = 6) Catch-Up
    territory_result = _territory_manager_catchup(
        state=state,
        elig_draw=elig_draw,
        monthly_base=monthly_base,
        transfer_cutoff=transfer_cutoff,
        land_catchup=land_catchup,
        territory_hierarchy=h.territory,
        max_draw_month=max_draw_month,
        max_month=max_month,
    )

    # 5. Territory -> Region -> Area hierarchy mapping
    hierarchy_map = map_regions_to_areas(
        df=prior_hit.select("TerritoryID", "EE ID").with_columns(
            territory_to_region_id("TerritoryID").alias("RegionID")
        ),
        rd_to_ad=state.source("RDtoAD"),
        data_period=state.data_period,
        region_col="RegionID",
        area_col="AreaID",
    )

    # 6. Manager (RD & AD) per-month eligibility & current-month active status
    mgr_monthly_elig, mgr_current_active = _manager_status(
        state=state,
        elig_draw=elig_draw,
        transfer_cutoff=transfer_cutoff,
        territory_hierarchy=h.territory,
        max_draw_month=max_draw_month,
    )

    # 7. Region (Hierarchy = 5) Catch-Up
    terr_for_rd = (
        hierarchy_map.join(land_catchup, on=["TerritoryID", "EE ID"], how="left")
        .with_columns(pl.col("LandCatchUpPay").fill_null(0.0))
        .join(missed_months, on=["TerritoryID", "EE ID"], how="left")
        .join(
            mgr_monthly_elig.select(
                pl.col("TerritoryID").alias("RegionID"),
                pl.col("DrawMonth").alias("MissedMonth"),
                "EffectiveElig",
            ),
            on=["RegionID", "MissedMonth"],
            how="left",
        )
        .group_by("RegionID", "TerritoryID", "EE ID", "LandCatchUpPay")
        .agg(
            (pl.col("BaseDraw") * pl.col("EffectiveElig").fill_null(0.0))
            .fill_null(0.0)
            .sum()
            .alias("RDWeightedCatchUp")
        )
    )

    region_result = (
        terr_for_rd.join(
            mgr_current_active.select(
                pl.col("TerritoryID").alias("RegionID"),
                pl.col("EE ID").alias("_mgr_ee_id"),
                "IsActiveCurrentMonth",
            ),
            on="RegionID",
            how="left",
        )
        .group_by("RegionID", "_mgr_ee_id", "IsActiveCurrentMonth")
        .agg(
            (pl.col("LandCatchUpPay").mean() * cfg.region_pay_multiplier).alias(
                "LandCatchUpPay"
            ),
            (pl.col("RDWeightedCatchUp").mean() * cfg.region_pay_multiplier).alias(
                "_rd_cu"
            ),
        )
        .with_columns(
            pl.when(
                pl.lit(max_month < 6) & pl.col("IsActiveCurrentMonth").fill_null(False)
            )
            .then(pl.col("_rd_cu"))
            .otherwise(0.0)
            .alias("CatchUpPay")
        )
        .select(
            pl.col("RegionID").alias("TerritoryID"),
            pl.col("_mgr_ee_id").alias("EE ID"),
            "LandCatchUpPay",
            "CatchUpPay",
        )
    )

    # 8. Area (Hierarchy = 4) Catch-Up (agnostic to both TM and RD eligibility)
    terr_for_ad = (
        hierarchy_map.join(land_catchup, on=["TerritoryID", "EE ID"], how="left")
        .with_columns(pl.col("LandCatchUpPay").fill_null(0.0))
        .join(missed_months, on=["TerritoryID", "EE ID"], how="left")
        .join(
            mgr_monthly_elig.select(
                pl.col("TerritoryID").alias("AreaID"),
                pl.col("DrawMonth").alias("MissedMonth"),
                "EffectiveElig",
            ),
            on=["AreaID", "MissedMonth"],
            how="left",
        )
        .group_by("AreaID", "RegionID", "TerritoryID", "EE ID", "LandCatchUpPay")
        .agg(
            (pl.col("BaseDraw") * pl.col("EffectiveElig").fill_null(0.0))
            .fill_null(0.0)
            .sum()
            .alias("ADWeightedCatchUp")
        )
    )

    region_for_ad = terr_for_ad.group_by("AreaID", "RegionID").agg(
        (pl.col("LandCatchUpPay").mean() * cfg.region_pay_multiplier).alias(
            "RegionLandCatchUpPay"
        ),
        (pl.col("ADWeightedCatchUp").mean() * cfg.region_pay_multiplier).alias(
            "RegionADWeightedCatchUp"
        ),
    )

    area_result = (
        region_for_ad.join(
            mgr_current_active.select(
                pl.col("TerritoryID").alias("AreaID"),
                pl.col("EE ID").alias("_mgr_ee_id"),
                "IsActiveCurrentMonth",
            ),
            on="AreaID",
            how="left",
        )
        .group_by("AreaID", "_mgr_ee_id", "IsActiveCurrentMonth")
        .agg(
            area_avg_expr(
                "RegionLandCatchUpPay",
                fixed_divisors=cfg.area_fixed_divisors,
                area_col="AreaID",
                round_digits=None,
            ).alias("LandCatchUpPay"),
            area_avg_expr(
                "RegionADWeightedCatchUp",
                fixed_divisors=cfg.area_fixed_divisors,
                area_col="AreaID",
                round_digits=None,
            ).alias("_ad_cu"),
        )
        .with_columns(
            pl.when(
                pl.lit(max_month < 6) & pl.col("IsActiveCurrentMonth").fill_null(False)
            )
            .then(pl.col("_ad_cu"))
            .otherwise(0.0)
            .alias("CatchUpPay")
        )
        .select(
            pl.col("AreaID").alias("TerritoryID"),
            pl.col("_mgr_ee_id").alias("EE ID"),
            "LandCatchUpPay",
            "CatchUpPay",
        )
    )

    # 9. Combine Territory, Region, and Area into final 14-column output
    combined = pl.concat(
        [territory_result, region_result, area_result], how="vertical"
    )

    catchup_payout = (
        elig_draw.filter(pl.col("DrawMonth") == max_draw_month)
        .join(combined, on=["TerritoryID", "EE ID"], how="left")
        .join(
            mgr_current_active.select("TerritoryID", "EE ID", "IsActiveCurrentMonth"),
            on=["TerritoryID", "EE ID"],
            how="left",
        )
        .with_columns(
            pl.when(
                (pl.col("Hierarchy") < h.territory)
                & ~pl.col("IsActiveCurrentMonth").fill_null(False)
            )
            .then(0.0)
            .otherwise(pl.col("Eligibility").cast(pl.Float64))
            .alias("Eligibility"),
            pl.col("LandCatchUpPay").fill_null(0.0),
            pl.col("CatchUpPay").fill_null(0.0),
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
