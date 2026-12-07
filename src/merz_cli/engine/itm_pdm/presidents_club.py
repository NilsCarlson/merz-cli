from datetime import date

import polars as pl

from .overrides import apply_pclub_alignment_overrides
from .rollup import map_regions_to_areas, territory_to_region_id
from .state import PipelineState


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


def calculate_presidents_club(state: PipelineState) -> pl.DataFrame:
    """Calculate YTD President's Club sales, goals, attainment, eligibility, and ranks."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm
    pclub_hire_cutoff = _pclub_hire_cutoff(state.roster_date, state.semester_start)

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

    # 6. Eligibility: Vacant, HireDate <= Oct 1, LOA <= 13 weeks, Transfer <= Oct 1, Terminations
    loa_fy = loas.select("EE ID", "FYLOADays").unique(subset=["EE ID"])
    transfer_dates = (
        transfers.select("EE ID", "Transfer Date").unique(subset=["EE ID"])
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
            pl.when((pl.col("FYLOADays").cast(pl.Float64) / 7.0) > 13.0)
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

    # 7. Rank shared territories (e.g. LU1030410) as one territory, then join back to reps
    terr_for_rank = elig_df.group_by("TerritoryID", "RepType", "Hierarchy").agg(
        pl.col("Eligibility").max(),
        pl.col("Volume").max(),
        pl.col("Goal").max(),
        pl.col("Attainment").max(),
    )

    ranked_terr = (
        terr_for_rank.with_columns(
            pl.col("Volume")
            .rank(method="min", descending=True)
            .over(["RepType", "Hierarchy"])
            .cast(pl.Int64)
            .alias("LandVolumeRank"),
            pl.col("Attainment")
            .rank(method="min", descending=True)
            .over(["RepType", "Hierarchy"])
            .cast(pl.Int64)
            .alias("LandAttainmentRank"),
            pl.col("Volume")
            .rank(method="min", descending=True)
            .over(["Eligibility", "RepType", "Hierarchy"])
            .cast(pl.Int64)
            .alias("VolumeRank"),
            pl.col("Attainment")
            .rank(method="min", descending=True)
            .over(["Eligibility", "RepType", "Hierarchy"])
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
            .over(["Eligibility", "RepType", "Hierarchy"])
            .cast(pl.Int64)
            .alias("VolumeTiebreakRank"),
            (
                (pl.len().over(["RepType", "Hierarchy", "Eligibility"]) * 0.10)
                .ceil()
                .cast(pl.Int64)
            ).alias("NumberQualify"),
            pl.struct(["LandScore", pl.col("Attainment").neg()])
            .rank(method="min")
            .over(["RepType", "Hierarchy"])
            .cast(pl.Int64)
            .alias("LandRank"),
            pl.struct(["Score", pl.col("Attainment").neg()])
            .rank(method="min")
            .over(["Eligibility", "RepType", "Hierarchy"])
            .cast(pl.Int64)
            .alias("Rank"),
        )
    )

    is_fy_end = state.roster_date.month == 6 and state.data_period.endswith("1")

    valid_pclub = (
        elig_df.join(
            ranked_terr.select(
                "TerritoryID",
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
            on="TerritoryID",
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
        )
    )

    return state.register("ValidPresidentsClub", valid_pclub)
