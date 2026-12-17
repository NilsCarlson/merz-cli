import polars as pl

from .overrides import (
    filter_payout_terminations,
    is_first_workday_hire_draw_eligible,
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
            pl.max_horizontal(
                pl.lit(0.0),
                (pl.col("LOADays").cast(pl.Float64) / pl.col("_month_days")).round(4),
            ).alias("LOAProration")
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
            pl.when(is_first_workday_hire_draw_eligible())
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
    terms = filter_payout_terminations(state.source("Terminations"), state)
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

    # -------------------------------------------------------------------------
    # Territory-level 30-day TM LOA flag (Hierarchy = 6 only).
    # Splits LOA days inclusively across Old/New territories for transfers
    # and never overwrites an existing 1 back to 0.
    # -------------------------------------------------------------------------
    transfer_ids = transfers.select(pl.col("EE ID").cast(pl.String)).unique()

    non_transfer_loa = (
        loas.with_columns(pl.col("EE ID").cast(pl.String))
        .join(
            roster.filter(pl.col("Hierarchy") == h.territory).select(
                "TerritoryID", pl.col("EE ID").cast(pl.String)
            ),
            on="EE ID",
            how="inner",
        )
        .join(transfer_ids, on="EE ID", how="anti")
        .with_columns(
            pl.when(pl.col("LOADays") >= cfg.loa_region_kicker_days)
            .then(1)
            .otherwise(0)
            .alias("_nt_loa30")
        )
        .group_by("TerritoryID", "EE ID")
        .agg(pl.col("_nt_loa30").max())
    )

    transfer_loas = loas.with_columns(pl.col("EE ID").cast(pl.String)).join(
        transfers.select(
            pl.col("EE ID").cast(pl.String),
            "PeriodTransferDate",
            "OldTerritoryID",
            "NewTerritoryID",
        ),
        on="EE ID",
        how="inner",
    )

    if transfer_loas.height > 0:
        old_end = pl.min_horizontal(
            pl.col("PeriodTransferDate") - pl.duration(days=1),
            pl.col("PeriodLOAEnd"),
        )
        old_split = transfer_loas.filter(pl.col("OldTerritoryID").is_not_null()).select(
            pl.col("OldTerritoryID").alias("TerritoryID"),
            pl.when(pl.col("PeriodLOAStart") <= old_end)
            .then((old_end - pl.col("PeriodLOAStart")).dt.total_days() + 1)
            .otherwise(0)
            .alias("TerrLOADays"),
        )
        new_start = pl.max_horizontal(
            pl.col("PeriodTransferDate"),
            pl.col("PeriodLOAStart"),
        )
        new_split = transfer_loas.filter(pl.col("NewTerritoryID").is_not_null()).select(
            pl.col("NewTerritoryID").alias("TerritoryID"),
            pl.when(new_start <= pl.col("PeriodLOAEnd"))
            .then((pl.col("PeriodLOAEnd") - new_start).dt.total_days() + 1)
            .otherwise(0)
            .alias("TerrLOADays"),
        )
        transfer_loa_by_terr = (
            pl.concat([old_split, new_split], how="vertical")
            .with_columns(
                pl.when(pl.col("TerrLOADays") >= cfg.loa_region_kicker_days)
                .then(1)
                .otherwise(0)
                .alias("_tr_loa30")
            )
            .group_by("TerritoryID")
            .agg(pl.col("_tr_loa30").max())
        )
    else:
        transfer_loa_by_terr = pl.DataFrame(
            schema={"TerritoryID": pl.String, "_tr_loa30": pl.Int32}
        )

    # Preserve 1 row per TM rep (e.g., 2 rows for shared territory LU1030410)
    terr_curve_loa = (
        curve_payout.filter(pl.col("Hierarchy") == h.territory)
        .select(
            "TerritoryID",
            pl.col("EE ID").cast(pl.String),
            "RepType",
            "Hierarchy",
            pl.col("Sales").cast(pl.Float64),
            pl.col("Goal").cast(pl.Float64),
            pl.col("Attainment").cast(pl.Float64),
            pl.col("TargetPay").cast(pl.Float64),
            pl.col("Payout").cast(pl.Float64),
        )
        .with_columns(
            territory_to_region_id("TerritoryID").alias("RegionID"),
            pl.len().over("TerritoryID").cast(pl.Float64).alias("TerrRepCount"),
        )
        .join(non_transfer_loa, on=["TerritoryID", "EE ID"], how="left")
        .join(transfer_loa_by_terr, on="TerritoryID", how="left")
        .with_columns(
            pl.max_horizontal(
                pl.col("_nt_loa30").fill_null(0),
                pl.col("_tr_loa30").fill_null(0),
            ).alias("LOAMoreThan30")
        )
        .drop("_nt_loa30", "_tr_loa30")
    )

    # -------------------------------------------------------------------------
    # Region 30-Day LOA Individual Optimal Inclusion (Hierarchy = 5).
    # Non-LOA TM rows form the baseline average; qualifying 30+ day LOA TM rows
    # are sorted descending by LOAPayout and cumulative prefixes find the exact
    # global maximum Region average.
    # -------------------------------------------------------------------------
    loa_kicker_expr = (
        pl.max_horizontal(
            pl.col("Payout"),
            pl.min_horizontal(pl.col("Payout"), pl.col("TargetPay")) + cfg.loa_terr_bonus,
        )
        if cfg.cap_loa_bonus_at_target
        else pl.col("Payout") + cfg.loa_terr_bonus
    )

    terr_loa_bonus = terr_curve_loa.with_columns(
        pl.when(
            (pl.col("LOAMoreThan30") == 1)
            & (pl.col("Attainment") >= cfg.loa_min_threshold)
        )
        .then(loa_kicker_expr)
        .otherwise(pl.col("Payout"))
        .alias("LOAPayout"),
        pl.when(
            (pl.col("LOAMoreThan30") == 1)
            & (
                (pl.col("Attainment") >= cfg.loa_min_threshold)
                | pl.lit(cfg.allow_sub90_loa_inclusion)
            )
        )
        .then(1)
        .otherwise(0)
        .alias("IsLOACandidate"),
    )

    region_full_metrics = (
        terr_loa_bonus.group_by("RegionID", "RepType")
        .agg(
            (pl.col("Sales") / pl.col("TerrRepCount")).sum().alias("Sales"),
            (pl.col("Goal") / pl.col("TerrRepCount")).sum().alias("Goal"),
            (pl.col("TargetPay").mean() * cfg.region_pay_multiplier)
            .round(2)
            .alias("TargetPay"),
        )
        .with_columns(
            pl.when(pl.col("Goal") == 0)
            .then(0.0)
            .otherwise(pl.col("Sales") / pl.col("Goal"))
            .alias("Attainment"),
            pl.lit(h.region).alias("Hierarchy"),
        )
        .rename({"RegionID": "TerritoryID"})
    )

    region_base_non_loa = (
        terr_loa_bonus.filter(pl.col("LOAMoreThan30") == 0)
        .group_by("RegionID", "RepType")
        .agg(
            pl.col("Payout").sum().alias("BaseSum"),
            pl.len().cast(pl.Float64).alias("BaseCount"),
        )
    )

    loa_candidates = (
        terr_loa_bonus.filter(pl.col("IsLOACandidate") == 1)
        .sort(
            ["RegionID", "RepType", "LOAPayout", "TerritoryID", "EE ID"],
            descending=[False, False, True, False, False],
        )
        .with_columns(
            pl.int_range(1, pl.len() + 1)
            .cast(pl.Float64)
            .over(["RegionID", "RepType"])
            .alias("rk"),
            pl.col("LOAPayout").cum_sum().over(["RegionID", "RepType"]).alias("CumLOASum"),
        )
    )

    prefix_frames: list[pl.DataFrame] = [
        region_base_non_loa.filter(pl.col("BaseCount") > 0).select(
            "RegionID",
            "RepType",
            (pl.col("BaseSum") / pl.col("BaseCount")).alias("AvgPayout"),
        )
    ]
    if loa_candidates.height > 0:
        prefix_frames.append(
            loa_candidates.join(
                region_base_non_loa, on=["RegionID", "RepType"], how="left"
            ).select(
                "RegionID",
                "RepType",
                (
                    (pl.col("BaseSum").fill_null(0.0) + pl.col("CumLOASum"))
                    / (pl.col("BaseCount").fill_null(0.0) + pl.col("rk"))
                ).alias("AvgPayout"),
            )
        )

    best_avg = (
        pl.concat(prefix_frames, how="vertical")
        .group_by("RegionID", "RepType")
        .agg(pl.col("AvgPayout").max().alias("MaxAvgPayout"))
        .rename({"RegionID": "TerritoryID"})
    )

    region_max_loa = (
        region_full_metrics.join(best_avg, on=["TerritoryID", "RepType"], how="left")
        .with_columns(
            (pl.col("MaxAvgPayout").fill_null(0.0) * cfg.region_pay_multiplier)
            .round(2)
            .alias("Payout")
        )
        .drop("MaxAvgPayout")
    )

    # Re-rollup Area from post-30-day-LOA Regions (independent of RD eligibility/LOA)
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

    # Combine all 4 hierarchies, deduplicating Territory rows to 1 per TerritoryID
    # so shared territories (LU1030410) never fan out when joined to eligibility rows.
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

    terr_elig_pay = (
        curve_payout.filter(pl.col("Hierarchy") == h.territory)
        .select(cols)
        .unique(subset=["TerritoryID"])
    )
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
        [terr_elig_pay, reg_elig_pay, area_elig_pay, nation_elig_pay],
        how="vertical_relaxed",
    ).unique(subset=["TerritoryID"])

    # Join eligibility (transfers separate), force Eligibility = 0 for terminations,
    # and apply TM-only M3-M4 new hire 80% guarantee floor (evaluated in any month).
    nh_months = new_hires.select("EE ID", "HireMonth").unique(subset=["EE ID"])
    curve_terms = (
        filter_payout_terminations(state.source("Terminations"), state)
        .select(
            pl.col("EmpID").alias("EE ID"),
            pl.lit(True).alias("_is_termed"),
        )
        .unique(subset=["EE ID"])
    )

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
        .join(curve_terms, on="EE ID", how="left")
        .with_columns(
            pl.when(pl.col("_is_termed").fill_null(False))
            .then(0.0)
            .otherwise(pl.col("Eligibility"))
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(
                (pl.col("Hierarchy") == h.territory) & pl.col("HireMonth").is_in([3, 4])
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
