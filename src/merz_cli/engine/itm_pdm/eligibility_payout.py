from datetime import date, timedelta

import polars as pl

from .overrides import (
    ABIGAIL_LAMB_ID,
    LARRY_WOODWARD_ID,
    PEYTON_LECOMPTE_ID,
)
from .rollup import (
    rollup_regions_to_areas,
    rollup_territories_to_regions,
    territory_to_region_id,
)
from .state import PipelineState


def calculate_eligibility_draw_payout(state: PipelineState) -> pl.DataFrame:
    """Apply monthly LOA, new-hire, transfer, and termination rules to draw payouts."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm

    draw_payout = state.get("ValidDrawPayout")
    new_hires = state.get("ValidNewHire")
    loas = state.get("ValidLoa")
    transfers = state.get("ValidTransfer")

    loa_lookup = loas.select(
        "EE ID", "LOA Start", "LOA End", "LOA Stipend Eligible"
    ).unique(subset=["EE ID"])

    # Monthly LOA proration & stipend
    with_loa = (
        draw_payout.join(loa_lookup, on="EE ID", how="left")
        .with_columns(
            pl.col("DrawMonth").dt.month_end().alias("_month_end"),
            (pl.col("DrawMonth").dt.month_end() + pl.duration(days=1)).alias(
                "_next_month"
            ),
        )
        .with_columns(
            (pl.col("_next_month") - pl.col("DrawMonth"))
            .dt.total_days()
            .cast(pl.Float64)
            .alias("_month_days"),
            pl.max_horizontal(pl.col("LOA Start"), pl.col("DrawMonth")).alias(
                "LOAStart"
            ),
            pl.max_horizontal(
                pl.min_horizontal(
                    pl.col("LOA End").fill_null(pl.col("DrawMonth")),
                    pl.col("_month_end"),
                ),
                pl.col("DrawMonth"),
            ).alias("LOAEnd"),
        )
        .with_columns(
            pl.when(
                pl.col("LOA Start").is_null()
                | (pl.col("LOAStart") >= pl.col("LOAEnd"))
            )
            .then(0)
            .otherwise((pl.col("LOAEnd") - pl.col("LOAStart")).dt.total_days() + 1)
            .alias("LOADays")
        )
        .with_columns(
            (pl.col("LOADays").cast(pl.Float64) / pl.col("_month_days"))
            .round(4)
            .alias("LOAProration")
        )
        .with_columns(
            pl.when(pl.col("LOAProration") > 0).then(0.0).otherwise(1.0).alias(
                "LOAEligibility"
            ),
            pl.when(pl.col("LOA Stipend Eligible") == "Y")
            .then(pl.col("LOAProration") * cfg.loa_monthly_stipend)
            .otherwise(0.0)
            .alias("LOAStipend"),
        )
    )

    # Monthly New Hire eligibility
    nh_lookup = new_hires.select("EE ID", "HireDate", "FullName").unique(
        subset=["EE ID"]
    )
    draw_elig = (
        with_loa.join(nh_lookup, on="EE ID", how="left")
        .with_columns(
            pl.when(
                (pl.col("EE ID") == PEYTON_LECOMPTE_ID)
                & (pl.col("HireDate") == date(2026, 8, 3))
                & (pl.col("DrawMonth") >= date(2026, 8, 1))
            )
            .then(1.0)
            .when(
                (pl.col("EE ID") == ABIGAIL_LAMB_ID)
                & (pl.col("HireDate") == date(2026, 7, 7))
                & (pl.col("DrawMonth") >= date(2026, 7, 1))
            )
            .then(1.0)
            .when(
                (pl.col("Hierarchy") == h.territory)
                & (pl.col("HireDate") > pl.col("DrawMonth"))
            )
            .then(0.0)
            .when(
                (pl.col("Hierarchy") != h.territory)
                & (pl.col("HireDate") > pl.col("DrawMonth"))
            )
            .then(
                (
                    pl.col("_next_month")
                    - pl.min_horizontal(pl.col("HireDate"), pl.col("_next_month"))
                )
                .dt.total_days()
                .cast(pl.Float64)
                / pl.col("_month_days")
            )
            .when(pl.col("FullName").is_not_null())
            .then(1.0)
            .otherwise(0.0)
            .alias("HireEligibility")
        )
        .with_columns(
            (pl.col("LOAEligibility") * pl.col("HireEligibility")).alias("Eligibility")
        )
    )

    # Mid-month transfer split for the latest DrawMonth
    max_draw_month = draw_payout["DrawMonth"].max()
    if max_draw_month is not None and transfers.height > 0:
        latest_draws = draw_payout.filter(pl.col("DrawMonth") == max_draw_month).with_columns(
            pl.col("DrawMonth").dt.month_end().alias("_m_end"),
            (pl.col("DrawMonth").dt.month_end() + pl.duration(days=1)).alias("_m_next"),
        ).with_columns(
            (pl.col("_m_next") - pl.col("DrawMonth"))
            .dt.total_days()
            .cast(pl.Float64)
            .alias("_m_days")
        )

        t_new = (
            transfers.join(
                latest_draws,
                left_on="NewTerritoryID",
                right_on="TerritoryID",
                how="inner",
                suffix="_d",
            )
            .filter(
                (pl.col("Transfer Date") > pl.col("DrawMonth"))
                & (pl.col("Transfer Date") <= pl.col("_m_end"))
            )
            .with_columns(
                (
                    (pl.col("_m_next") - pl.col("Transfer Date"))
                    .dt.total_days()
                    .cast(pl.Float64)
                    / pl.col("_m_days")
                ).alias("_elig")
            )
            .select(
                "EE ID",
                (pl.col("DrawPay") * pl.col("_elig")).alias("TransferDrawPay"),
                (pl.col("BonusPay") * pl.col("_elig")).alias("TransferBonusPay"),
            )
        )

        t_old = (
            transfers.join(
                latest_draws,
                left_on="OldTerritoryID",
                right_on="TerritoryID",
                how="inner",
                suffix="_d",
            )
            .filter(
                (pl.col("Transfer Date") > pl.col("DrawMonth"))
                & (pl.col("Transfer Date") <= pl.col("_m_end"))
            )
            .with_columns(
                (
                    (pl.col("Transfer Date") - pl.col("DrawMonth"))
                    .dt.total_days()
                    .cast(pl.Float64)
                    / pl.col("_m_days")
                ).alias("_elig")
            )
            .select(
                "EE ID",
                (pl.col("DrawPay") * pl.col("_elig")).alias("TransferDrawPay"),
                (pl.col("BonusPay") * pl.col("_elig")).alias("TransferBonusPay"),
            )
        )

        transfer_combined = (
            pl.concat([t_new, t_old], how="vertical")
            .group_by("EE ID")
            .agg(
                pl.col("TransferDrawPay").sum(),
                pl.col("TransferBonusPay").sum(),
            )
        )

        if transfer_combined.height > 0:
            draw_elig = (
                draw_elig.join(transfer_combined, on="EE ID", how="left")
                .with_columns(
                    pl.when(
                        (pl.col("DrawMonth") == max_draw_month)
                        & pl.col("TransferDrawPay").is_not_null()
                    )
                    .then(pl.col("TransferDrawPay"))
                    .otherwise(pl.col("DrawPay"))
                    .alias("DrawPay"),
                    pl.when(
                        (pl.col("DrawMonth") == max_draw_month)
                        & pl.col("TransferBonusPay").is_not_null()
                    )
                    .then(pl.col("TransferBonusPay"))
                    .otherwise(pl.col("BonusPay"))
                    .alias("BonusPay"),
                )
                .with_columns(
                    (pl.col("DrawPay") + pl.col("BonusPay")).alias("IntervalPay")
                )
                .drop("TransferDrawPay", "TransferBonusPay")
            )

    # Calculate eligible draw & bonus pay
    elig_draw = draw_elig.with_columns(
        (pl.col("DrawPay") * pl.col("Eligibility")).round(2).alias("EligDrawPay"),
        (pl.col("BonusPay") * pl.col("Eligibility")).round(2).alias("EligBonusPay"),
    )

    # Zero terminated employees where Term Date > DrawMonth
    terms = state.source("Terminations").with_columns(pl.col("EmpID").cast(str))
    if "DataPeriod" in terms.columns:
        terms = terms.filter(pl.col("DataPeriod") == state.data_period)
    if state.roster_date == date(2026, 10, 31) and state.data_period == "2026S2":
        terms = terms.filter(pl.col("EmpID") != LARRY_WOODWARD_ID)

    term_lookup = terms.select(
        pl.col("EmpID").alias("EE ID"),
        pl.col("Term Date"),
    ).unique(subset=["EE ID"])

    elig_draw = (
        elig_draw.join(term_lookup, on="EE ID", how="left")
        .with_columns(
            pl.when(
                pl.col("Term Date").is_not_null()
                & (pl.col("Term Date") > pl.col("DrawMonth"))
            )
            .then(0.0)
            .otherwise(pl.col("EligDrawPay"))
            .alias("EligDrawPay"),
            pl.when(
                pl.col("Term Date").is_not_null()
                & (pl.col("Term Date") > pl.col("DrawMonth"))
            )
            .then(0.0)
            .otherwise(pl.col("EligBonusPay"))
            .alias("EligBonusPay"),
        )
        .with_columns(
            (pl.col("EligDrawPay") + pl.col("EligBonusPay")).alias("EligIntervalPay")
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
            "LOAEligibility",
            "LOAStipend",
            "HireEligibility",
            "Eligibility",
            "EligDrawPay",
            "EligBonusPay",
            "EligIntervalPay",
        )
    )

    return state.register("ValidEligDrawPayout", elig_draw)


def calculate_eligibility_curve_payout(
    state: PipelineState,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Apply Region LOA +$3,750 max rule, transfer splits, and M3-M4 hire floor to curve payouts."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm

    curve_payout = state.get("ValidCurvePayout")
    loas = state.get("ValidLoa")
    roster = state.get("ValidReportRoster")
    elig_transfers_sep = state.get("ValidFullEligibilityTransfersSeparate")
    new_hires = state.get("ValidNewHire")
    transfers = state.get("ValidTransfer")

    # Min pay percent for Month 3 & 4 new hire guarantee (at 80% attainment)
    pay_curve = (
        state.source("PayCurve")
        .filter(
            (pl.col("DataPeriod") == state.data_period)
            & (pl.col("Attainment").cast(pl.Float64) <= cfg.new_hire_m34_min_attainment)
        )
    )
    m34_min_pay_pct = float(pay_curve["Payout"].max() or 0.0)

    # Territory LOA flags (including transfer-split LOA days)
    loa_by_terr = (
        loas.join(roster.select("EE ID", "TerritoryID"), on="EE ID", how="left")
        .filter(pl.col("TerritoryID").is_not_null())
        .group_by("TerritoryID")
        .agg(pl.col("MoreThan30").max().alias("LOAMoreThan30"))
    )

    terr_curve_loa = (
        curve_payout.filter(pl.col("Hierarchy") == h.territory)
        .select(
            "TerritoryID",
            "RepType",
            "Hierarchy",
            "Sales",
            "Goal",
            "Attainment",
            "TargetPay",
            "Payout",
        )
        .unique()
        .join(loa_by_terr, on="TerritoryID", how="left")
        .with_columns(
            pl.col("LOAMoreThan30").fill_null(0),
            territory_to_region_id("TerritoryID").alias("RegionID"),
        )
    )

    # Adjust LOAMoreThan30 for reps who transferred during/around LOA
    transfer_loas = (
        loas.join(
            transfers.select(
                "EE ID", "PeriodTransferDate", "OldTerritoryID", "NewTerritoryID"
            ),
            on="EE ID",
            how="inner",
        )
        .with_columns(
            pl.max_horizontal(
                pl.lit(0),
                (
                    pl.min_horizontal(
                        pl.col("PeriodTransferDate"),
                        pl.col("PeriodLOAEnd") + pl.duration(days=1),
                    )
                    - pl.col("PeriodLOAStart")
                ).dt.total_days(),
            ).alias("OldLOADays"),
            pl.max_horizontal(
                pl.lit(0),
                (pl.col("PeriodLOAEnd") - pl.col("PeriodTransferDate")).dt.total_days(),
            ).alias("NewLOADays"),
        )
    )

    if transfer_loas.height > 0:
        old_flags = transfer_loas.filter(pl.col("OldTerritoryID").is_not_null()).select(
            pl.col("OldTerritoryID").alias("TerritoryID"),
            pl.col("OldLOADays"),
        )
        new_flags = transfer_loas.filter(pl.col("NewTerritoryID").is_not_null()).select(
            pl.col("NewTerritoryID").alias("TerritoryID"),
            pl.col("NewLOADays"),
        )
        terr_curve_loa = (
            terr_curve_loa.join(old_flags, on="TerritoryID", how="left")
            .with_columns(
                pl.when(pl.col("OldLOADays").is_not_null())
                .then(
                    pl.when(
                        (pl.col("LOAMoreThan30") == 0)
                        & (pl.col("OldLOADays") >= cfg.loa_region_kicker_days)
                    )
                    .then(1)
                    .otherwise(0)
                )
                .otherwise(pl.col("LOAMoreThan30"))
                .alias("LOAMoreThan30")
            )
            .drop("OldLOADays")
            .join(new_flags, on="TerritoryID", how="left")
            .with_columns(
                pl.when(pl.col("NewLOADays").is_not_null())
                .then(
                    pl.when(
                        (pl.col("LOAMoreThan30") == 0)
                        & (pl.col("NewLOADays") >= cfg.loa_region_kicker_days)
                    )
                    .then(1)
                    .otherwise(0)
                )
                .otherwise(pl.col("LOAMoreThan30"))
                .alias("LOAMoreThan30")
            )
            .drop("NewLOADays")
        )

    # Candidate 1: Region payout excluding MoreThan30 LOA territories
    region_no_loa = rollup_territories_to_regions(
        terr_curve_loa.filter(pl.col("LOAMoreThan30") == 0),
        group_by=["RepType"],
        sum_cols=["Sales", "Goal"],
        avg_mult_cols=["TargetPay", "Payout"],
        region_multiplier=cfg.region_pay_multiplier,
        shared_territories=(),
        attainment_pair=("Sales", "Goal", None),
        round_avg_mult=2,
    ).with_columns(pl.lit(h.region).alias("Hierarchy"))

    # Candidate 2: Region payout including MoreThan30 territories with +$3,750 bonus if Attainment >= 0.9
    terr_loa_bonus = terr_curve_loa.with_columns(
        pl.when(
            (pl.col("LOAMoreThan30") == 1)
            & (pl.col("Attainment") >= cfg.loa_min_threshold)
        )
        .then(pl.col("Payout") + cfg.loa_terr_bonus)
        .otherwise(pl.col("Payout"))
        .alias("LOAPayout")
    )
    region_loa_adj = (
        rollup_territories_to_regions(
            terr_loa_bonus.filter(
                (pl.col("LOAMoreThan30") == 0)
                | (
                    (pl.col("LOAMoreThan30") == 1)
                    & (pl.col("LOAPayout") > pl.col("Payout"))
                )
            ),
            group_by=["RepType"],
            sum_cols=["Sales", "Goal"],
            avg_mult_cols=["TargetPay", "LOAPayout"],
            region_multiplier=cfg.region_pay_multiplier,
            shared_territories=(),
            attainment_pair=("Sales", "Goal", None),
            round_avg_mult=2,
        )
        .rename({"LOAPayout": "Payout"})
        .with_columns(pl.lit(h.region).alias("Hierarchy"))
    )

    # Take max(RegionLOAAdjPayout, RegionNoLOAPayout) per Region
    region_max_loa = (
        region_loa_adj.join(
            region_no_loa.select("TerritoryID", pl.col("Payout").alias("_no_loa_pay")),
            on="TerritoryID",
            how="inner",
        )
        .with_columns(
            pl.max_horizontal(pl.col("Payout"), pl.col("_no_loa_pay")).alias("Payout")
        )
        .drop("_no_loa_pay")
    )

    # Re-rollup Area from LOA-adjusted Regions
    area_loa_adj = (
        rollup_regions_to_areas(
            region_max_loa,
            rd_to_ad=state.source("RDtoAD"),
            data_period=state.data_period,
            group_by=["RepType"],
            sum_cols=["Sales", "Goal"],
            avg_plain_cols=["TargetPay"],
            avg_fixed_cols=["Payout"],
            fixed_divisors=cfg.area_fixed_divisors,
            attainment_pair=("Sales", "Goal", None),
            round_fixed=2,
        )
        .with_columns(
            pl.col("TargetPay").round(2),
            pl.lit(h.area).alias("Hierarchy"),
        )
    )

    # Combine all 4 hierarchies
    cols = [
        "TerritoryID",
        "RepType",
        "EE ID",
        "Hierarchy",
        "Sales",
        "Goal",
        "Attainment",
        "TargetPay",
        "Payout",
    ]
    roster_ids = roster.select("TerritoryID", "EE ID").unique(subset=["TerritoryID"])

    terr_elig_pay = curve_payout.filter(pl.col("Hierarchy") == h.territory).select(cols)
    reg_elig_pay = (
        region_max_loa.join(roster_ids, on="TerritoryID", how="left")
        .with_columns(
            pl.col("EE ID").fill_null(pl.col("TerritoryID") + pl.lit("-VACANT"))
        )
        .select(cols)
    )
    area_elig_pay = (
        area_loa_adj.join(roster_ids, on="TerritoryID", how="left")
        .with_columns(
            pl.col("EE ID").fill_null(pl.col("TerritoryID") + pl.lit("-VACANT"))
        )
        .select(cols)
    )
    nation_elig_pay = curve_payout.filter(pl.col("Hierarchy") == h.nation).select(cols)

    full_loa_adj = pl.concat(
        [terr_elig_pay, reg_elig_pay, area_elig_pay, nation_elig_pay], how="vertical"
    ).unique(subset=["TerritoryID"])

    # Join eligibility (transfers separate) and apply M3-M4 new hire minimum floor
    nh_months = new_hires.select("EE ID", "HireMonth").unique(subset=["EE ID"])
    is_m6 = state.semester_month_num == 6

    curve_transfers_sep = (
        elig_transfers_sep.join(
            full_loa_adj.select(
                "TerritoryID",
                "Sales",
                "Goal",
                "Attainment",
                "TargetPay",
                pl.col("Payout").alias("LandPayout"),
            ),
            on="TerritoryID",
            how="left",
        )
        .join(nh_months, on="EE ID", how="left", suffix="_nh")
        .with_columns(
            pl.when(
                pl.lit(is_m6) & pl.col("HireMonth").is_in([3, 4])
            )
            .then(
                pl.max_horizontal(
                    pl.col("LandPayout") * pl.col("Eligibility"),
                    pl.lit(m34_min_pay_pct) * pl.col("TargetPay") * pl.col("Eligibility"),
                )
            )
            .otherwise(pl.col("LandPayout") * pl.col("Eligibility"))
            .alias("Payout"),
            pl.lit(state.sales_date).alias("SalesDataDate"),
        )
        .select(
            "DataPeriod",
            pl.col("SalesDataDate").alias("DataDate"),
            pl.col("DataDate").alias("RosterDataDate"),
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
            "Eligibility",
            "Sales",
            "Goal",
            "Attainment",
            "TargetPay",
            "LandPayout",
            "Payout",
        )
    )
    state.register("ValidEligCurvePayoutTransfersSeparate", curve_transfers_sep)

    # Employee-level combined payout
    emp_names = roster.select("EE ID", "FullName").unique(subset=["EE ID"])
    elig_curve_payout = (
        curve_transfers_sep.group_by("DataPeriod", "DataDate", "RosterDataDate", "EE ID")
        .agg(
            pl.col("Eligibility").sum(),
            pl.col("Payout").sum(),
        )
        .join(emp_names, on="EE ID", how="left")
        .select(
            "DataPeriod",
            "DataDate",
            "RosterDataDate",
            "EE ID",
            "Eligibility",
            "Payout",
            "FullName",
        )
    )
    state.register("ValidEligCurvePayout", elig_curve_payout)

    return curve_transfers_sep, elig_curve_payout
