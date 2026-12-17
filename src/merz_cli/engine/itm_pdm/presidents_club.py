from datetime import date

import polars as pl

from .overrides import (
    PCLUB_LOA_EXCLUSIONS,
    PCLUB_TRANSFER_EXCLUSIONS,
    apply_pclub_alignment_overrides,
)
from .rollup import map_regions_to_areas, territory_to_region_id
from .state import PipelineState

COMBINE_EFFECTIVE_DATE = date(2026, 11, 30)


def _pclub_hire_cutoff(roster_date: date, semester_start: date) -> date:
    """October 1st of the active fiscal year."""
    if roster_date.month <= 6:
        return date(roster_date.year - 1, 10, 1)
    return date(semester_start.year, 10, 1)


def _prev_fy_semester(data_period: str) -> str | None:
    """Return prior semester within the same fiscal year, or None for H1 (S2)."""
    if data_period.endswith("1"):
        return f"{int(data_period[:4]) - 1}S2"
    return None


def _fiscal_context(roster_date: date) -> tuple[date, int, int, date]:
    """Return (current_month, current_fy, current_fq, fy_start) for a July-June FY."""
    current_month = date(roster_date.year, roster_date.month, 1)
    current_fy = roster_date.year + 1 if roster_date.month >= 7 else roster_date.year
    current_fq = ((roster_date.month + 5) % 12) // 3 + 1
    fy_start = date(roster_date.year if roster_date.month >= 7 else roster_date.year - 1, 7, 1)
    return current_month, current_fy, current_fq, fy_start


def _load_capital_ytd_sales_by_region(
    state: PipelineState,
    current_month: date,
    fy_start: date,
) -> pl.DataFrame:
    """Sum YTD [Merz Revenue] by Region from CAPITAL_Sales for PayoutMonth == current_month."""
    empty = pl.DataFrame(schema={"RegionID": pl.String, "CapitalSales": pl.Float64})
    if not state.has_source("CAPITAL_Sales"):
        return empty
    cs = state.source("CAPITAL_Sales")
    if cs.height == 0:
        return empty

    pm_col = (
        pl.col("PayoutMonth").cast(pl.Date)
        if cs.schema["PayoutMonth"] != pl.String
        else pl.col("PayoutMonth").str.to_date("%Y-%m-%d")
    )
    ym_date = (
        pl.col("Year-Mo").cast(pl.String).str.strip_chars() + pl.lit("-01")
    ).str.to_date("%Y-%m-%d", strict=False)

    return (
        cs.with_columns(pm_col.alias("_pm"), ym_date.alias("_ym_date"))
        .filter(
            (pl.col("_pm") == current_month)
            & pl.col("Emp ID").is_not_null()
            & pl.col("_ym_date").is_not_null()
            & (pl.col("_ym_date") >= fy_start)
            & (pl.col("_ym_date") <= state.roster_date)
        )
        .group_by(pl.col("Region").cast(pl.String).str.strip_chars().alias("RegionID"))
        .agg(
            pl.col("Merz Revenue")
            .cast(pl.Float64)
            .fill_null(0.0)
            .sum()
            .round(2)
            .alias("CapitalSales")
        )
    )


def _load_capital_ytd_goals_by_region(
    state: PipelineState,
    current_fy: int,
    current_fq: int,
) -> pl.DataFrame:
    """Sum quarterly Capital RD goals where FiscalYear == current_fy and FiscalQuarter <= current_fq."""
    empty = pl.DataFrame(schema={"RegionID": pl.String, "CapitalGoal": pl.Float64})
    if not state.has_source("CAPITAL_PClubGoals"):
        return empty
    cg = state.source("CAPITAL_PClubGoals")
    if cg.height == 0:
        return empty
    return (
        cg.filter(
            (pl.col("FiscalYear").cast(pl.Int64) == current_fy)
            & (pl.col("FiscalQuarter").cast(pl.Int64) <= current_fq)
        )
        .group_by(pl.col("RegionID").cast(pl.String).str.strip_chars().alias("RegionID"))
        .agg(pl.col("Goal").cast(pl.Float64).sum().alias("CapitalGoal"))
    )


def _has_capital_data(state: PipelineState, current_month: date) -> bool:
    if not state.has_source("CAPITAL_Sales"):
        return False
    cs = state.source("CAPITAL_Sales")
    if cs.height == 0:
        return False
    pm_col = (
        pl.col("PayoutMonth").cast(pl.Date)
        if cs.schema["PayoutMonth"] != pl.String
        else pl.col("PayoutMonth").str.to_date("%Y-%m-%d")
    )
    return cs.filter(pm_col == current_month).height > 0


def _has_tom_data(state: PipelineState, current_month: date) -> bool:
    if not state.has_source("PresidentsClubManualPerformance"):
        return False
    mp = state.source("PresidentsClubManualPerformance")
    if mp.height == 0:
        return False
    pm_col = (
        pl.col("PayoutMonth").cast(pl.Date)
        if mp.schema["PayoutMonth"] != pl.String
        else pl.col("PayoutMonth").str.to_date("%Y-%m-%d")
    )
    return (
        mp.filter(
            (pm_col == current_month)
            & (pl.col("TerritoryID").cast(pl.String).str.strip_chars() == "LU3000000")
        ).height
        > 0
    )


def calculate_presidents_club(
    state: PipelineState,
    *,
    combine_capital: bool | None = None,
    combine_ad: bool | None = None,
) -> pl.DataFrame:
    """Calculate YTD President's Club sales, goals, attainment, eligibility, and ranks."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm
    pclub_hire_cutoff = _pclub_hire_cutoff(state.roster_date, state.semester_start)
    current_month, current_fy, current_fq, fy_start = _fiscal_context(state.roster_date)

    use_combine_capital = (
        state.roster_date >= COMBINE_EFFECTIVE_DATE
        if combine_capital is None
        else combine_capital
    )
    use_combine_ad = (
        state.roster_date >= COMBINE_EFFECTIVE_DATE
        if combine_ad is None
        else combine_ad
    )

    has_capital_data = (
        _has_capital_data(state, current_month)
        if (use_combine_capital or use_combine_ad)
        else False
    )
    has_tom_data = (
        _has_tom_data(state, current_month) if use_combine_ad else False
    )

    roster = state.get("ValidReportRoster")
    new_hires = state.get("ValidNewHire")
    loas = state.get("ValidLoa")
    transfers = state.get("ValidTransfer")
    hybrids = state.source("HybridTerritories").filter(
        pl.col("DataPeriod") == state.data_period
    )
    rd_to_ad = state.source("RDtoAD")

    # PClub territory adjustments for current period
    if state.has_source("PresidentsClubTerritoryAdjustments"):
        pclub_adj = state.source("PresidentsClubTerritoryAdjustments").filter(
            pl.col("DataPeriod") == state.data_period
        )
    else:
        pclub_adj = pl.DataFrame(
            schema={
                "TerritoryID": pl.String,
                "AdjustmentSales": pl.Float64,
                "AdjustmentGoals": pl.Float64,
                "DataPeriod": pl.String,
            }
        )

    # 1. Current Semester Sales (hybrids separate + PClub adjustment sales)
    sales = state.get("ValidSalesAdjustedHybridsSeparate").filter(
        (pl.col("Credit_Date") >= state.semester_start)
        & (pl.col("Credit_Date") <= state.semester_end)
    )
    if pclub_adj.height > 0:
        adj_sales = pclub_adj.select(
            "TerritoryID",
            pl.col("AdjustmentSales").cast(pl.Float64).alias("Net_Value"),
            pl.lit(state.semester_end).alias("Credit_Date"),
            pl.lit(state.data_period).alias("DataPeriod"),
        )
        sales = pl.concat([sales, adj_sales], how="diagonal_relaxed")

    # 2. Rep Alignment (TerritoryID, EE ID, RepType, Hierarchy, StartDate)
    active_transfers = (
        transfers.filter(
            (pl.col("Transfer Date") >= state.semester_start)
            & (pl.col("Transfer Date") <= state.semester_end)
            & (pl.col("DataPeriod") == state.data_period)
        )
        .select("EE ID", "NewTerritoryID", "Transfer Date")
        .unique(subset=["EE ID"])
    )
    nh_dates = new_hires.select(
        "EE ID", pl.col("HireDate").alias("_nh_hire_date")
    ).unique(subset=["EE ID"])

    rep_alignment = (
        roster.join(active_transfers, on="EE ID", how="left")
        .with_columns(
            pl.coalesce(pl.col("NewTerritoryID"), pl.col("TerritoryID")).alias(
                "TerritoryID"
            ),
            pl.coalesce(pl.col("Transfer Date"), pl.col("HireDate")).alias("StartDate"),
        )
        .join(nh_dates, on="EE ID", how="left")
        .with_columns(
            pl.coalesce(pl.col("_nh_hire_date"), pl.col("StartDate")).alias("StartDate")
        )
        .select("TerritoryID", "EE ID", "RepType", "Hierarchy", "StartDate")
        .pipe(apply_pclub_alignment_overrides, state.data_period)
    )

    # 3. Align sales to Territory, Region, and Area start dates & exclude hybrid PDS rows
    terr_align = rep_alignment.select("TerritoryID", "EE ID", "StartDate")
    reg_align = (
        rep_alignment.filter(pl.col("Hierarchy") == h.region)
        .select(
            pl.col("TerritoryID").alias("RegionID"),
            pl.col("StartDate").alias("RegionStartDate"),
        )
        .unique(subset=["RegionID"])
    )
    area_align = (
        rep_alignment.filter(pl.col("Hierarchy") == h.area)
        .select(
            pl.col("TerritoryID").alias("AreaID"),
            pl.col("StartDate").alias("AreaStartDate"),
        )
        .unique(subset=["AreaID"])
    )

    aligned_sales = (
        sales.join(terr_align, on="TerritoryID", how="left")
        .with_columns(
            pl.col("StartDate").fill_null(date(1900, 1, 1)),
            territory_to_region_id("TerritoryID").alias("RegionID"),
        )
        .join(reg_align, on="RegionID", how="left")
        .with_columns(pl.col("RegionStartDate").fill_null(date(1900, 1, 1)))
        .pipe(
            map_regions_to_areas,
            rd_to_ad=rd_to_ad,
            data_period=state.data_period,
            region_col="RegionID",
            area_col="AreaID",
        )
        .join(area_align, on="AreaID", how="left")
        .with_columns(pl.col("AreaStartDate").fill_null(date(1900, 1, 1)))
        .join(
            hybrids.select(
                "TerritoryID",
                pl.col("TerritoryID").alias("_hybrid_id"),
                pl.col("RepTypeInj").alias("_hybrid_inj"),
            ),
            on="TerritoryID",
            how="left",
        )
        .filter(
            pl.col("_hybrid_id").is_null()
            | (pl.col("RepType") == pl.col("_hybrid_inj"))
        )
    )

    # Territory sales (per TerritoryID, EE ID, deduplicated per TerritoryID)
    terr_sales = (
        aligned_sales.filter(pl.col("Credit_Date") >= pl.col("StartDate"))
        .group_by("TerritoryID", "EE ID")
        .agg(pl.col("Net_Value").sum().alias("Sales"))
        .group_by("TerritoryID")
        .agg(pl.col("Sales").max())
    )

    # Region & Area sales (deduplicated on transaction key so shared territory LU1030410 isn't doubled)
    tx_dedup_cols = [
        c
        for c in [
            "UniqueKey",
            "TerritoryID",
            "MaterialID",
            "Credit_Date",
            "Sales_Document",
            "Ship_To_Party",
            "Net_Value",
            "Buying_Loc",
            "BrandName",
        ]
        if c in aligned_sales.columns
    ]

    reg_sales = (
        aligned_sales.select([*tx_dedup_cols, "RegionID", "RegionStartDate"])
        .unique()
        .filter(pl.col("Credit_Date") >= pl.col("RegionStartDate"))
        .group_by(pl.col("RegionID").alias("TerritoryID"))
        .agg(pl.col("Net_Value").sum().alias("Sales"))
    )

    area_sales = (
        aligned_sales.select([*tx_dedup_cols, "AreaID", "AreaStartDate"])
        .unique()
        .filter(pl.col("Credit_Date") >= pl.col("AreaStartDate"))
        .group_by(pl.col("AreaID").alias("TerritoryID"))
        .agg(pl.col("Net_Value").sum().alias("Sales"))
    )

    sales_rollup = pl.concat([terr_sales, reg_sales, area_sales], how="vertical")

    # 4. Current Semester YTD Goals (Month <= roster_date, excluding hybrid PDS)
    filtered_goals = (
        state.get("ValidGoalsAdjustedMonthBrand")
        .filter(
            (pl.col("DataPeriod") == state.data_period)
            & (pl.col("Month") <= state.roster_date)
        )
        .join(
            hybrids.select(
                "TerritoryID",
                pl.col("TerritoryID").alias("_hybrid_id"),
                pl.col("RepTypeInj").alias("_hybrid_inj"),
            ),
            on="TerritoryID",
            how="left",
        )
        .filter(
            pl.col("_hybrid_id").is_null()
            | (pl.col("RepType") == pl.col("_hybrid_inj"))
        )
    )

    adj_goals_by_terr = (
        pclub_adj.group_by("TerritoryID").agg(
            pl.col("AdjustmentGoals").cast(pl.Float64).sum().alias("_adj_goal")
        )
        if pclub_adj.height > 0
        else pl.DataFrame(schema={"TerritoryID": pl.String, "_adj_goal": pl.Float64})
    )

    terr_goals = (
        filtered_goals.group_by("TerritoryID")
        .agg(pl.col("Goal").sum())
        .join(adj_goals_by_terr, on="TerritoryID", how="left")
        .with_columns((pl.col("Goal") + pl.col("_adj_goal").fill_null(0.0)).alias("Goal"))
        .select("TerritoryID", "Goal")
    )

    reg_goals = (
        terr_goals.with_columns(territory_to_region_id("TerritoryID").alias("RegionID"))
        .group_by(pl.col("RegionID").alias("TerritoryID"))
        .agg(pl.col("Goal").sum())
    )

    area_goals = (
        map_regions_to_areas(
            reg_goals,
            rd_to_ad=rd_to_ad,
            data_period=state.data_period,
            region_col="TerritoryID",
            area_col="AreaID",
        )
        .group_by(pl.col("AreaID").alias("TerritoryID"))
        .agg(pl.col("Goal").sum())
    )

    goals_rollup = pl.concat([terr_goals, reg_goals, area_goals], how="vertical")

    # Combine current sales & goals with RepAlignment
    current_perf = (
        goals_rollup.join(sales_rollup, on="TerritoryID", how="left")
        .with_columns(pl.col("Sales").fill_null(0.0))
        .join(rep_alignment, on="TerritoryID", how="inner")
        .select("TerritoryID", "EE ID", "RepType", "Hierarchy", "Sales", "Goal")
    )

    # 5. Roll in prior-semester YTD performance for S1 (H2 of FY) runs if cached
    prev_period = _prev_fy_semester(state.data_period)
    hist_pclub_table = (
        "HistoricalPresidentsClub"
        if state.has_source("HistoricalPresidentsClub")
        else ("ValidPresidentsClub" if state.has_source("ValidPresidentsClub") else None)
    )
    if prev_period is not None and hist_pclub_table is not None:
        prev_hist = state.source(hist_pclub_table).filter(
            pl.col("DataPeriod") == prev_period
        )
        if prev_hist.height > 0:
            max_date = prev_hist["DataDate"].max()
            prev_perf = (
                prev_hist.filter(pl.col("DataDate") == max_date)
                .with_columns(pl.col("EE ID").cast(pl.String))
                .select(
                    "EE ID",
                    pl.col("Hierarchy").alias("_prev_hier"),
                    pl.col("Volume").cast(pl.Float64).alias("_prev_sales"),
                    pl.col("Goal").cast(pl.Float64).alias("_prev_goal"),
                )
                .unique(subset=["EE ID"])
            )
            ytd_perf = (
                current_perf.join(prev_perf, on="EE ID", how="left")
                .with_columns(
                    pl.when(pl.col("Hierarchy") == pl.col("_prev_hier"))
                    .then(pl.col("Sales") + pl.col("_prev_sales").fill_null(0.0))
                    .otherwise(pl.col("Sales"))
                    .round(2)
                    .alias("Sales"),
                    pl.when(pl.col("Hierarchy") == pl.col("_prev_hier"))
                    .then(pl.col("Goal") + pl.col("_prev_goal").fill_null(0.0))
                    .otherwise(pl.col("Goal"))
                    .alias("Goal"),
                )
                .drop("_prev_hier", "_prev_sales", "_prev_goal")
            )
        else:
            ytd_perf = current_perf.with_columns(pl.col("Sales").round(2))
    else:
        ytd_perf = current_perf.with_columns(pl.col("Sales").round(2))

    # Apply PClub territory adjustments again at YTD level if any (only when >0)
    ytd_perf = ytd_perf.with_columns(
        pl.when(pl.col("Goal") == 0)
        .then(0.0)
        .otherwise((pl.col("Sales") / pl.col("Goal")).round(3))
        .alias("Attainment")
    )

    # 5b. Phase 1 & Phase 2: Capital RDs, Carla's Capital AD add-on, and Tom Maxwell
    cap_sales_by_reg = (
        _load_capital_ytd_sales_by_region(state, current_month, fy_start)
        if has_capital_data
        else pl.DataFrame(schema={"RegionID": pl.String, "CapitalSales": pl.Float64})
    )
    cap_goals_by_reg = (
        _load_capital_ytd_goals_by_region(state, current_fy, current_fq)
        if (use_combine_capital or use_combine_ad)
        else pl.DataFrame(schema={"RegionID": pl.String, "CapitalGoal": pl.Float64})
    )

    if use_combine_capital and state.has_source("SalesRoster"):
        sr = state.source("SalesRoster")
        cap_rd_roster = (
            sr.filter(
                (pl.col("BusinessUnit") == "Capital")
                & pl.col("RegionID").is_not_null()
                & (pl.col("RegionID").cast(pl.String).str.strip_chars() != "")
            )
            .select(
                pl.col("RegionID").cast(pl.String).str.strip_chars().alias("RegionID"),
                pl.col("RBMID").cast(pl.String).str.strip_chars().alias("EE ID"),
            )
            .unique(subset=["RegionID", "EE ID"])
        )
        cap_rd_perf = (
            cap_rd_roster.join(cap_sales_by_reg, on="RegionID", how="left")
            .join(cap_goals_by_reg, on="RegionID", how="left")
            .with_columns(
                pl.col("CapitalGoal").fill_null(0.0).alias("Goal"),
                (
                    pl.col("CapitalSales").fill_null(0.0)
                    if has_capital_data
                    else pl.lit(None, dtype=pl.Float64)
                ).alias("Sales"),
            )
            .with_columns(
                (
                    pl.when(pl.col("Goal") == 0.0)
                    .then(0.0)
                    .otherwise((pl.col("Sales") / pl.col("Goal")).round(3))
                    if has_capital_data
                    else pl.lit(None, dtype=pl.Float64)
                ).alias("Attainment"),
                pl.lit("Capital").alias("RepType"),
                pl.lit(h.region).cast(pl.Int64).alias("Hierarchy"),
            )
            .select(
                pl.col("RegionID").alias("TerritoryID"),
                "EE ID",
                "RepType",
                "Hierarchy",
                "Sales",
                "Goal",
                "Attainment",
            )
        )
        ytd_perf = pl.concat(
            [
                ytd_perf.with_columns(
                    pl.col("Hierarchy").cast(pl.Int64),
                    pl.col("Sales").cast(pl.Float64),
                    pl.col("Goal").cast(pl.Float64),
                    pl.col("Attainment").cast(pl.Float64),
                ),
                cap_rd_perf,
            ],
            how="vertical",
        )

    if use_combine_ad and state.has_source("SalesRoster"):
        sr = state.source("SalesRoster")
        # 1. Carla Dolomont (LU1030000) Capital add-on across Capital regions rolling up to her Division
        cap_ad_regions = (
            sr.filter(
                (pl.col("BusinessUnit") == "Capital")
                & pl.col("Division").is_not_null()
                & (pl.col("Division").cast(pl.String).str.strip_chars() != "")
                & pl.col("RegionID").is_not_null()
                & (pl.col("RegionID").cast(pl.String).str.strip_chars() != "")
            )
            .select(
                pl.col("Division").cast(pl.String).str.strip_chars().alias("TerritoryID"),
                pl.col("RegionID").cast(pl.String).str.strip_chars().alias("RegionID"),
            )
            .unique()
        )
        if cap_ad_regions.height > 0:
            cap_ad_sales = (
                cap_ad_regions.join(cap_sales_by_reg, on="RegionID", how="left")
                .group_by("TerritoryID")
                .agg(pl.col("CapitalSales").fill_null(0.0).sum().round(2).alias("_cap_ad_sales"))
            )
            cap_ad_goals = (
                cap_ad_regions.join(cap_goals_by_reg, on="RegionID", how="left")
                .group_by("TerritoryID")
                .agg(pl.col("CapitalGoal").fill_null(0.0).sum().alias("_cap_ad_goal"))
            )
            cap_ad_divs = cap_ad_regions.select("TerritoryID").unique().with_columns(
                pl.lit(True).alias("_is_cap_ad")
            )
            is_target_ad = pl.col("_is_cap_ad").fill_null(False) & (pl.col("Hierarchy") == h.area)
            combined_goal = pl.col("Goal").fill_null(0.0) + pl.col("_cap_ad_goal").fill_null(0.0)
            combined_sales = (
                pl.col("Sales").fill_null(0.0) + pl.col("_cap_ad_sales").fill_null(0.0)
            ).round(2)

            ytd_perf = (
                ytd_perf.join(cap_ad_divs, on="TerritoryID", how="left")
                .join(cap_ad_sales, on="TerritoryID", how="left")
                .join(cap_ad_goals, on="TerritoryID", how="left")
                .with_columns(
                    pl.when(is_target_ad)
                    .then(
                        combined_sales
                        if has_capital_data
                        else pl.lit(None, dtype=pl.Float64)
                    )
                    .otherwise(pl.col("Sales"))
                    .alias("Sales"),
                    pl.when(is_target_ad)
                    .then(combined_goal)
                    .otherwise(pl.col("Goal"))
                    .alias("Goal"),
                    pl.when(is_target_ad)
                    .then(
                        pl.when(combined_goal == 0.0)
                        .then(0.0)
                        .otherwise((combined_sales / combined_goal).round(3))
                        if has_capital_data
                        else pl.lit(None, dtype=pl.Float64)
                    )
                    .otherwise(pl.col("Attainment"))
                    .alias("Attainment"),
                )
                .drop("_is_cap_ad", "_cap_ad_sales", "_cap_ad_goal")
            )

        # 2. Tom Maxwell (LU3000000, BusinessUnit = 'CORPORATE ACCOUNTS', RepType = 'CA')
        tom_roster = (
            sr.filter(
                (pl.col("BusinessUnit") == "CORPORATE ACCOUNTS")
                & (pl.col("Area") == "LU3000000")
            )
            .select(
                pl.col("Area").cast(pl.String).str.strip_chars().alias("TerritoryID"),
                pl.col("ABMID").cast(pl.String).str.strip_chars().alias("EE ID"),
            )
            .unique(subset=["TerritoryID", "EE ID"])
        )
        if tom_roster.height > 0:
            if has_tom_data:
                mp = state.source("PresidentsClubManualPerformance")
                pm_col = (
                    pl.col("PayoutMonth").cast(pl.Date)
                    if mp.schema["PayoutMonth"] != pl.String
                    else pl.col("PayoutMonth").str.to_date("%Y-%m-%d")
                )
                tom_manual = (
                    mp.filter(pm_col == current_month)
                    .select(
                        pl.col("TerritoryID").cast(pl.String).str.strip_chars(),
                        pl.col("Volume").cast(pl.Float64).alias("Sales"),
                        pl.col("Goal").cast(pl.Float64).alias("Goal"),
                    )
                    .unique(subset=["TerritoryID"])
                )
            else:
                tom_manual = pl.DataFrame(
                    schema={"TerritoryID": pl.String, "Sales": pl.Float64, "Goal": pl.Float64}
                )

            tom_perf = (
                tom_roster.join(tom_manual, on="TerritoryID", how="left")
                .with_columns(
                    pl.when(
                        pl.lit(not has_tom_data)
                        | pl.col("Sales").is_null()
                        | pl.col("Goal").is_null()
                        | (pl.col("Goal") == 0.0)
                    )
                    .then(pl.lit(None, dtype=pl.Float64))
                    .otherwise((pl.col("Sales") / pl.col("Goal")).round(3))
                    .alias("Attainment"),
                    pl.lit("CA").alias("RepType"),
                    pl.lit(h.area).cast(pl.Int64).alias("Hierarchy"),
                )
                .select("TerritoryID", "EE ID", "RepType", "Hierarchy", "Sales", "Goal", "Attainment")
            )
            ytd_perf = pl.concat(
                [
                    ytd_perf.with_columns(
                        pl.col("Hierarchy").cast(pl.Int64),
                        pl.col("Sales").cast(pl.Float64),
                        pl.col("Goal").cast(pl.Float64),
                        pl.col("Attainment").cast(pl.Float64),
                    ),
                    tom_perf,
                ],
                how="vertical",
            )

    # 6. Eligibility: Vacant, HireDate <= Oct 1, Cumulative FY LOA < 91 days, Transfer <= Oct 1, Terminations
    # Carry prior-semester S2 LOAs into S1 runs via HistoricalLoa, deduplicate cross-semester
    # spells by ([EE ID], [LOA Start]) preferring current DataPeriod, clamp negative FYLOADays to 0,
    # and sum TotalFYLOADays per employee.
    loa_cols = [
        pl.col("EE ID").cast(pl.String),
        pl.col("LOA Start").cast(pl.Date),
        pl.col("FYLOADays").cast(pl.Float64),
        pl.col("DataPeriod").cast(pl.String),
    ]
    loa_frames = [loas.select(loa_cols)]
    if state.data_period.endswith("1") and state.has_source("HistoricalLoa"):
        prev_period = f"{int(state.data_period[:4]) - 1}S2"
        hist_loas = state.source("HistoricalLoa").filter(
            pl.col("DataPeriod").cast(pl.String) == prev_period
        )
        if hist_loas.height > 0:
            loa_frames.append(hist_loas.select(loa_cols))

    loa_fy = (
        pl.concat(loa_frames, how="vertical")
        .filter(~pl.col("EE ID").is_in(PCLUB_LOA_EXCLUSIONS))
        .with_columns(
            pl.when(pl.col("DataPeriod") == state.data_period)
            .then(0)
            .otherwise(1)
            .alias("_prio")
        )
        .sort("_prio")
        .unique(subset=["EE ID", "LOA Start"], keep="first")
        .with_columns(
            pl.when(pl.col("FYLOADays") > 0)
            .then(pl.col("FYLOADays"))
            .otherwise(0.0)
            .alias("_clamped_days")
        )
        .group_by("EE ID")
        .agg(pl.col("_clamped_days").sum().alias("TotalFYLOADays"))
    )
    transfer_dates = (
        transfers.filter(~pl.col("EE ID").cast(pl.String).is_in(PCLUB_TRANSFER_EXCLUSIONS))
        .select("EE ID", "Transfer Date")
        .unique(subset=["EE ID"])
    )
    termed = (
        state.source("Terminations")
        .with_columns(pl.col("EmpID").cast(str))
        .select(pl.col("EmpID").alias("EE ID"), pl.col("Term Date"))
        .unique(subset=["EE ID"])
    )

    elig_df = (
        ytd_perf.join(nh_dates, on="EE ID", how="left")
        .join(loa_fy, on="EE ID", how="left")
        .join(transfer_dates, on="EE ID", how="left")
        .join(termed, on="EE ID", how="left")
        .with_columns(
            pl.when(pl.col("RepType") == "Hybrid")
            .then(pl.lit("Injectables"))
            .otherwise(pl.col("RepType"))
            .alias("RepType"),
            pl.when(pl.col("EE ID").str.contains("VACANT"))
            .then(0)
            .when(pl.col("Hierarchy") < h.territory)
            .then(1)
            .when(pl.col("_nh_hire_date") <= pclub_hire_cutoff)
            .then(1)
            .otherwise(0)
            .alias("Eligibility"),
        )
        .with_columns(
            pl.when(pl.col("TotalFYLOADays").fill_null(0.0) >= 91.0)
            .then(0)
            .otherwise(pl.col("Eligibility"))
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(pl.col("Transfer Date") > pclub_hire_cutoff)
            .then(0)
            .otherwise(pl.col("Eligibility"))
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(pl.col("Term Date").is_not_null())
            .then(0)
            .otherwise(pl.col("Eligibility"))
            .alias("Eligibility")
        )
        .select(
            "TerritoryID",
            "EE ID",
            "Eligibility",
            "RepType",
            "Hierarchy",
            pl.col("Sales").alias("Volume"),
            "Goal",
            "Attainment",
        )
    )

    # 6b. Assign RankingGroup from PresidentsClubRankingGroupMap (preserving RepType)
    if state.has_source("PresidentsClubRankingGroupMap"):
        rg_map = (
            state.source("PresidentsClubRankingGroupMap")
            .filter(pl.col("DataPeriod") == state.data_period)
            .select(
                pl.col("RepType").cast(pl.String),
                pl.col("Hierarchy").cast(pl.Int64),
                pl.col("RankingGroup").cast(pl.String).alias("_mapped_group"),
            )
            .unique(subset=["RepType", "Hierarchy"])
        )
    else:
        rg_map = pl.DataFrame(
            schema={"RepType": pl.String, "Hierarchy": pl.Int64, "_mapped_group": pl.String}
        )

    elig_df = (
        elig_df.with_columns(pl.col("Hierarchy").cast(pl.Int64))
        .join(rg_map, on=["RepType", "Hierarchy"], how="left")
        .with_columns(
            pl.when(
                pl.lit(not use_combine_capital)
                & (pl.col("RepType") == "PDS")
                & (pl.col("Hierarchy") == h.region)
            )
            .then(pl.lit("PDM-RD"))
            .when(
                pl.lit(not use_combine_ad)
                & (pl.col("RepType") == "Injectables")
                & (pl.col("Hierarchy") == h.area)
            )
            .then(pl.lit("ITM-AD"))
            .when(
                pl.lit(not use_combine_ad)
                & (pl.col("RepType") == "PDS")
                & (pl.col("Hierarchy") == h.area)
            )
            .then(pl.lit("PDM-AD"))
            .otherwise(
                pl.coalesce(
                    pl.col("_mapped_group"),
                    pl.concat_str([pl.col("RepType"), pl.lit("-"), pl.col("Hierarchy").cast(pl.String)]),
                )
            )
            .alias("RankingGroup")
        )
        .drop("_mapped_group")
    )

    # 7. Rank shared territories (e.g. LU1030410) as one territory, partitioned by RankingGroup
    terr_for_rank = elig_df.group_by("TerritoryID", "RepType", "Hierarchy", "RankingGroup").agg(
        pl.col("Eligibility").max(),
        pl.col("Volume").max(),
        pl.col("Goal").max(),
        pl.col("Attainment").max(),
    )

    ranked_terr = (
        terr_for_rank.with_columns(
            pl.col("Volume")
            .rank(method="min", descending=True)
            .over(["RankingGroup"])
            .cast(pl.Int64)
            .alias("LandVolumeRank"),
            pl.col("Attainment")
            .rank(method="min", descending=True)
            .over(["RankingGroup"])
            .cast(pl.Int64)
            .alias("LandAttainmentRank"),
            pl.col("Volume")
            .rank(method="min", descending=True)
            .over(["Eligibility", "RankingGroup"])
            .cast(pl.Int64)
            .alias("VolumeRank"),
            pl.col("Attainment")
            .rank(method="min", descending=True)
            .over(["Eligibility", "RankingGroup"])
            .cast(pl.Int64)
            .alias("AttainmentRank"),
        )
        .with_columns(
            (
                pl.col("LandVolumeRank") * cfg.pclub_volume_weight
                + pl.col("LandAttainmentRank") * cfg.pclub_attainment_weight
            )
            .round(1)
            .alias("LandScore"),
            (
                pl.col("VolumeRank") * cfg.pclub_volume_weight
                + pl.col("AttainmentRank") * cfg.pclub_attainment_weight
            )
            .round(1)
            .alias("Score"),
        )
        .with_columns(
            pl.struct(["Score", pl.col("Volume").neg()])
            .rank(method="min")
            .over(["Eligibility", "RankingGroup"])
            .cast(pl.Int64)
            .alias("VolumeTiebreakRank"),
            (
                (pl.len().over(["RankingGroup", "Eligibility"]) * 0.10)
                .ceil()
                .cast(pl.Int64)
            ).alias("NumberQualify"),
            pl.struct(["LandScore", pl.col("Attainment").neg()])
            .rank(method="min")
            .over(["RankingGroup"])
            .cast(pl.Int64)
            .alias("LandRank"),
            pl.struct(["Score", pl.col("Attainment").neg()])
            .rank(method="min")
            .over(["Eligibility", "RankingGroup"])
            .cast(pl.Int64)
            .alias("Rank"),
        )
    )

    is_fy_end = state.roster_date.month == 6 and state.data_period.endswith("1")

    is_masked = (
        (
            pl.lit(use_combine_capital and not has_capital_data)
            & (pl.col("RankingGroup") == "PDM-CAP-RD")
        )
        | (
            pl.lit(use_combine_ad and (not has_capital_data or not has_tom_data))
            & (pl.col("RankingGroup") == "MERZ-AD")
        )
    )

    valid_pclub = (
        elig_df.join(
            ranked_terr.select(
                "TerritoryID",
                "RepType",
                "Hierarchy",
                "LandVolumeRank",
                "LandAttainmentRank",
                "VolumeRank",
                "AttainmentRank",
                "LandScore",
                "Score",
                "VolumeTiebreakRank",
                "NumberQualify",
                "LandRank",
                "Rank",
            ),
            on=["TerritoryID", "RepType", "Hierarchy"],
            how="left",
        )
        .with_columns(
            pl.when(pl.lit(is_fy_end) & (pl.col("Rank") == pl.col("NumberQualify")))
            .then(pl.max_horizontal(pl.col("Rank"), pl.col("VolumeTiebreakRank")))
            .when(pl.lit(is_fy_end) & (pl.col("Rank") == (pl.col("NumberQualify") + 1)))
            .then(pl.min_horizontal(pl.col("Rank"), pl.col("VolumeTiebreakRank")))
            .otherwise(pl.col("Rank"))
            .alias("QualifyRank")
        )
        .with_columns(
            pl.when(pl.lit(is_fy_end))
            .then(
                pl.when(
                    (pl.col("QualifyRank") <= pl.col("NumberQualify"))
                    & (pl.col("Attainment") >= 1.0)
                )
                .then(1)
                .otherwise(0)
            )
            .when(pl.col("QualifyRank") <= pl.col("NumberQualify"))
            .then(1)
            .otherwise(0)
            .alias("Qualify"),
            pl.lit(state.sales_date).alias("DataDate"),
            pl.lit(state.roster_date).alias("RosterDataDate"),
            pl.lit(state.data_period).alias("DataPeriod"),
        )
        .with_columns(
            pl.when(is_masked).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("LandVolumeRank")).alias("LandVolumeRank"),
            pl.when(is_masked).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("LandAttainmentRank")).alias("LandAttainmentRank"),
            pl.when(is_masked).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("VolumeRank")).alias("VolumeRank"),
            pl.when(is_masked).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("AttainmentRank")).alias("AttainmentRank"),
            pl.when(is_masked).then(pl.lit(None, dtype=pl.Float64)).otherwise(pl.col("LandScore")).alias("LandScore"),
            pl.when(is_masked).then(pl.lit(None, dtype=pl.Float64)).otherwise(pl.col("Score")).alias("Score"),
            pl.when(is_masked).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("LandRank")).alias("LandRank"),
            pl.when(is_masked).then(pl.lit(None, dtype=pl.Int64)).otherwise(pl.col("QualifyRank")).alias("QualifyRank"),
            pl.when(is_masked).then(pl.lit(0)).otherwise(pl.col("Qualify")).alias("Qualify"),
        )
        .select(
            "DataDate",
            "RosterDataDate",
            "DataPeriod",
            "TerritoryID",
            "EE ID",
            "Eligibility",
            "RepType",
            "Hierarchy",
            "Volume",
            "Goal",
            "Attainment",
            "LandVolumeRank",
            "LandAttainmentRank",
            "VolumeRank",
            "AttainmentRank",
            "LandScore",
            "Score",
            "LandRank",
            pl.col("QualifyRank").alias("Rank"),
            "Qualify",
            "RankingGroup",
        )
    )

    return state.register("ValidPresidentsClub", valid_pclub)
