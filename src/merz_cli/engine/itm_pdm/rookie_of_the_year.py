"""Rookie of the Year (ROY) eligibility, ranking, and qualification calculation.

Implements `mz-data-process/valid-process/ROOKIE_OF_THE_YEAR_CALCULATION_SPEC.md`
(`dbo.ProcessValidRookieOfTheYear` in `valid_rookieoftheyear_sp.sql`):
  - Three Territory Manager (`Hierarchy = 6`) teams: `ITM-ROY`, `PDM-ROY`, `CTM-ROY` (excludes CSS).
  - Reuses ITM & PDM YTD Volume/Goal/Attainment from `ValidPresidentsClub`.
  - Computes CTM YTD revenue from `CAPITAL_Sales` (`[Emp ID]`, `PayoutMonth = CurrentMonth`)
    against uniform quarterly goals in `CAPITAL_CTMUniformGoals`, with strict NULL lag masking.
  - First-Monday-on-or-after-October-1 entry window cutoffs for adjacent fiscal years.
  - Full disqualifier pipeline: vacant, outside entry window, rehires (`RosterAuditChange`),
    cumulative FY LOA >= 91 days (with S2 -> S1 carry-over via `HistoricalLoa`), current-FY
    post-cutoff transfers, terminations (`Term Date <= roster_date`), and period-scoped
    `RookieOfTheYearOverrides`.
  - Rookie-only re-ranking within `RankingGroup`, June FY-end #1 volume tie-breaker +
    100% attainment floor, retaining ineligible candidate rows with NULL ranks.
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl

from .state import PipelineState

_ITM_JOB_CODES = ("INTERMGR", "SRMGRINJ")
_PDM_JOB_CODES = ("POTDESP", "SPOTDESP")
_CTM_JOB_CODES = ("USCTM", "USSCTM", "USSECTM")
_ISS_JOB_CODES = ("ACCSPCLT", "USSASIS")
_TM_JOB_CODES = _ITM_JOB_CODES + _PDM_JOB_CODES + _CTM_JOB_CODES


def _first_monday_on_or_after(d: date) -> date:
    """Return the first Monday on or after date d (Monday = 0)."""
    return d + timedelta(days=(7 - d.weekday()) % 7)


def _to_date_col(col_name: str, schema: dict[str, pl.DataType]) -> pl.Expr:
    """Normalize a Date / Datetime / String column to pl.Date."""
    dtype = schema.get(col_name)
    if dtype == pl.Date:
        return pl.col(col_name)
    if dtype is not None and dtype.is_temporal():
        return pl.col(col_name).cast(pl.Date)
    return pl.col(col_name).cast(pl.String).str.strip_chars().str.slice(0, 10).str.to_date(
        "%Y-%m-%d", strict=False
    )


def _parse_roster_date_col(df: pl.DataFrame, col_name: str = "DataDate") -> pl.Expr:
    dtype = df.schema.get(col_name)
    if dtype == pl.Date:
        return pl.col(col_name)
    if dtype is not None and dtype.is_temporal():
        return pl.col(col_name).cast(pl.Date)
    s = pl.col(col_name).cast(pl.String).str.strip_chars()
    return pl.coalesce(
        s.str.to_date("%Y-%m-%d", strict=False),
        s.str.to_date("%Y%m%d", strict=False),
    )


def _empty_roy_frame() -> pl.DataFrame:
    return pl.DataFrame(
        schema={
            "DataDate": pl.Date,
            "RosterDataDate": pl.Date,
            "DataPeriod": pl.String,
            "TerritoryID": pl.String,
            "EE ID": pl.String,
            "RookieEntryDate": pl.Date,
            "EntryType": pl.String,
            "Eligibility": pl.Int32,
            "RepType": pl.String,
            "Hierarchy": pl.Int64,
            "RankingGroup": pl.String,
            "Volume": pl.Float64,
            "Goal": pl.Float64,
            "Attainment": pl.Float64,
            "VolumeRank": pl.Int64,
            "AttainmentRank": pl.Int64,
            "Score": pl.Float64,
            "Rank": pl.Int64,
            "Qualify": pl.Int32,
        }
    )


def calculate_rookie_of_the_year(state: PipelineState) -> pl.DataFrame:
    """Calculate Rookie of the Year eligibility, rankings, and qualification."""
    h = state.config.hierarchy
    cfg = state.config.itm_pdm

    roster_date = state.roster_date
    data_period = state.data_period
    if roster_date == date(2026, 7, 1):
        data_period = f"{data_period[:5]}1"
        pclub_hire_date = date(2025, 10, 1)
    else:
        pclub_hire_date = date(state.fy_start.year, 10, 1)

    current_month = date(roster_date.year, roster_date.month, 1)
    current_fy = roster_date.year + 1 if roster_date.month >= 7 else roster_date.year
    current_fq = ((roster_date.month + 5) % 12) // 3 + 1
    fy_start = date(
        roster_date.year if roster_date.month >= 7 else roster_date.year - 1,
        7,
        1,
    )
    prior_oct1 = date(pclub_hire_date.year - 1, pclub_hire_date.month, pclub_hire_date.day)
    current_fy_cutoff = _first_monday_on_or_after(pclub_hire_date)
    prior_fy_cutoff = _first_monday_on_or_after(prior_oct1)
    is_june_s1 = roster_date.month == 6 and data_period.endswith("1")

    # Check Capital data availability for CurrentMonth
    has_capital_data = False
    cap_sales_curr = pl.DataFrame()
    if state.has_source("CAPITAL_Sales"):
        raw_cap = state.source("CAPITAL_Sales")
        if raw_cap.height > 0 and "PayoutMonth" in raw_cap.columns:
            cap_sales_curr = raw_cap.with_columns(
                _to_date_col("PayoutMonth", raw_cap.schema).alias("_payout_month")
            ).filter(pl.col("_payout_month") == current_month)
            has_capital_data = cap_sales_curr.height > 0

    # Uniform CTM quarterly cumulative goal
    ctm_goal = 0.0
    if state.has_source("CAPITAL_CTMUniformGoals"):
        raw_goals = state.source("CAPITAL_CTMUniformGoals")
        if raw_goals.height > 0:
            g_sum = (
                raw_goals.filter(
                    (pl.col("FiscalYear").cast(pl.Int64) == current_fy)
                    & (pl.col("FiscalQuarter").cast(pl.Int64) <= current_fq)
                )["Goal"]
                .cast(pl.Float64)
                .sum()
            )
            ctm_goal = float(g_sum or 0.0)

    # -------------------------------------------------------------------------
    # 1. Base Territory Manager YTD Performance (ITM, PDM, and CTM)
    # -------------------------------------------------------------------------
    pclub = state.get("ValidPresidentsClub")
    itm_pdm_base = pclub.filter(
        (pl.col("Hierarchy") == h.territory)
        & pl.col("RepType").is_in(["Injectables", "PDS"])
    ).select(
        pl.col("TerritoryID").cast(pl.String),
        pl.col("EE ID").cast(pl.String),
        pl.col("RepType").cast(pl.String),
        pl.col("Hierarchy").cast(pl.Int64),
        pl.col("Volume").cast(pl.Float64),
        pl.col("Goal").cast(pl.Float64),
        pl.col("Attainment").cast(pl.Float64),
    )

    # SalesRoster slice for roster_date
    raw_sr = (
        state.source("SalesRoster")
        if state.has_source("SalesRoster")
        else pl.DataFrame(
            schema={
                "TerritoryID": pl.String,
                "TerritoryName": pl.String,
                "TBMID": pl.String,
                "TBMDateHired": pl.String,
                "BusinessUnit": pl.String,
            }
        )
    )
    if "DataDate" in raw_sr.columns and raw_sr.height > 0:
        sr_slice = raw_sr.filter(_parse_roster_date_col(raw_sr, "DataDate") == roster_date)
    else:
        sr_slice = raw_sr

    ctm_roster = (
        sr_slice.filter(
            (pl.col("BusinessUnit").cast(pl.String) == "Capital")
            & pl.col("TerritoryID").is_not_null()
            & (pl.col("TerritoryID").cast(pl.String).str.strip_chars() != "")
            & ~pl.col("TerritoryName")
            .cast(pl.String)
            .fill_null("")
            .str.to_uppercase()
            .str.contains("CSS")
        )
        .select(
            pl.col("TerritoryID").cast(pl.String).alias("TerritoryID"),
            pl.when(
                pl.col("TBMID").is_null()
                | (pl.col("TBMID").cast(pl.String).str.strip_chars() == "")
            )
            .then(pl.col("TerritoryID").cast(pl.String) + pl.lit("-VACANT"))
            .otherwise(pl.col("TBMID").cast(pl.String).str.strip_chars())
            .alias("EE ID"),
        )
        .unique()
    )

    if has_capital_data and cap_sales_curr.height > 0:
        ctm_sales = (
            cap_sales_curr.filter(
                pl.col("Emp ID").is_not_null() & pl.col("Year-Mo").is_not_null()
            )
            .with_columns(
                pl.col("Emp ID").cast(pl.String).str.strip_chars().alias("EE ID"),
                (pl.col("Year-Mo").cast(pl.String).str.strip_chars() + pl.lit("-01"))
                .str.to_date("%Y-%m-%d", strict=False)
                .alias("_ym_date"),
                pl.col("Merz Revenue").cast(pl.Float64).fill_null(0.0).alias("_rev"),
            )
            .filter(
                pl.col("_ym_date").is_not_null()
                & (pl.col("_ym_date") >= fy_start)
                & (pl.col("_ym_date") <= roster_date)
            )
            .group_by("EE ID")
            .agg(pl.col("_rev").sum().round(2).alias("_sales"))
        )
    else:
        ctm_sales = pl.DataFrame(schema={"EE ID": pl.String, "_sales": pl.Float64})

    if ctm_roster.height > 0:
        ctm_base = (
            ctm_roster.join(ctm_sales, on="EE ID", how="left")
            .with_columns(
                pl.lit("Capital").alias("RepType"),
                pl.lit(h.territory).cast(pl.Int64).alias("Hierarchy"),
                pl.when(pl.lit(has_capital_data))
                .then(pl.col("_sales").fill_null(0.0))
                .otherwise(pl.lit(None).cast(pl.Float64))
                .alias("Volume"),
                pl.lit(ctm_goal).cast(pl.Float64).alias("Goal"),
            )
            .with_columns(
                pl.when(pl.lit(not has_capital_data))
                .then(pl.lit(None).cast(pl.Float64))
                .when(pl.lit(ctm_goal == 0.0))
                .then(pl.lit(0.0))
                .otherwise((pl.col("Volume") / pl.lit(ctm_goal)).round(3))
                .alias("Attainment")
            )
            .select(
                "TerritoryID",
                "EE ID",
                "RepType",
                "Hierarchy",
                "Volume",
                "Goal",
                "Attainment",
            )
        )
        base_perf = pl.concat([itm_pdm_base, ctm_base], how="vertical")
    else:
        base_perf = itm_pdm_base

    if base_perf.height == 0:
        return state.register("ValidRookieOfTheYear", _empty_roy_frame())

    # -------------------------------------------------------------------------
    # 2. External Hire Dates & Eligible Transfer Dates
    # -------------------------------------------------------------------------
    if sr_slice.height > 0:
        roster_hire_dates = (
            sr_slice.filter(
                pl.col("BusinessUnit").cast(pl.String).is_in(["Injectables", "PDS", "Capital"])
                & pl.col("TBMID").is_not_null()
                & (pl.col("TBMID").cast(pl.String).str.strip_chars() != "")
                & ~pl.col("TBMID").cast(pl.String).str.to_uppercase().str.contains("VACANT")
            )
            .select(
                pl.col("TBMID").cast(pl.String).str.strip_chars().alias("EE ID"),
                _to_date_col("TBMDateHired", sr_slice.schema).alias("RosterHireDate"),
            )
            .group_by("EE ID")
            .agg(pl.col("RosterHireDate").max())
        )
    else:
        roster_hire_dates = pl.DataFrame(
            schema={"EE ID": pl.String, "RosterHireDate": pl.Date}
        )

    raw_nh = state.source("NewHires") if state.has_source("NewHires") else pl.DataFrame()
    if raw_nh.height > 0:
        nh_fallback = (
            raw_nh.filter(pl.col("EmpID").is_not_null())
            .select(
                pl.col("EmpID").cast(pl.String).str.strip_chars().alias("EE ID"),
                _to_date_col("Hire Date", raw_nh.schema).alias("NewHireDate"),
            )
            .filter(pl.col("NewHireDate") <= roster_date)
            .group_by("EE ID")
            .agg(pl.col("NewHireDate").max())
        )
    else:
        nh_fallback = pl.DataFrame(schema={"EE ID": pl.String, "NewHireDate": pl.Date})

    # Eligible transfer moves from ValidTransfer + Transfers
    transfer_move_frames: list[pl.DataFrame] = []
    valid_transfers = state.get("ValidTransfer")
    if valid_transfers.height > 0:
        vt_moves = valid_transfers.select(
            pl.col("EE ID").cast(pl.String).alias("EE ID"),
            _to_date_col("Transfer Date", valid_transfers.schema).alias("TransferDate"),
            pl.col("Action").cast(pl.String).fill_null("").alias("_action"),
            pl.col("OldTerritoryID").cast(pl.String).fill_null("").alias("_old_terr"),
        ).filter(
            (pl.col("TransferDate") > prior_fy_cutoff)
            & (pl.col("TransferDate") <= roster_date)
        )
        transfer_move_frames.append(vt_moves)

    raw_transfers = state.source("Transfers") if state.has_source("Transfers") else pl.DataFrame()
    if raw_transfers.height > 0:
        t_moves = raw_transfers.select(
            pl.col("EmpID").cast(pl.String).alias("EE ID"),
            _to_date_col("Transfer Date", raw_transfers.schema).alias("TransferDate"),
            pl.col("Action").cast(pl.String).fill_null("").alias("_action"),
            pl.col("Old Territory ID").cast(pl.String).fill_null("").alias("_old_terr"),
        ).filter(
            (pl.col("TransferDate") > prior_fy_cutoff)
            & (pl.col("TransferDate") <= roster_date)
        )
        transfer_move_frames.append(t_moves)

    if transfer_move_frames:
        tt_moves = (
            pl.concat(transfer_move_frames, how="vertical")
            .with_columns(
                pl.when(
                    pl.col("_action").str.contains("Inside Sales")
                    | pl.col("_action").str.contains("ISS")
                    | pl.col("_old_terr").str.starts_with("LU203")
                )
                .then(pl.lit("ISS Transfer"))
                .when(
                    pl.col("_action").str.starts_with("Transfer from Injectables to Capital")
                    | pl.col("_action").str.starts_with("Transfer from PDS to Capital")
                )
                .then(pl.lit("Field-to-CTM Transfer"))
                .otherwise(pl.lit(None).cast(pl.String))
                .alias("EntryType")
            )
            .filter(pl.col("EntryType").is_not_null())
            .group_by("EE ID", "EntryType")
            .agg(pl.col("TransferDate").min())
        )
    else:
        tt_moves = pl.DataFrame(
            schema={"EE ID": pl.String, "EntryType": pl.String, "TransferDate": pl.Date}
        )

    # RosterAuditChange: eligible moves, ineligible role transfers, and rehires
    raw_audit = (
        state.source("RosterAuditChange")
        if state.has_source("RosterAuditChange")
        else pl.DataFrame()
    )
    if raw_audit.height > 0:
        audit_norm = raw_audit.select(
            pl.col("Employee Number").cast(pl.String).str.strip_chars().alias("EE ID"),
            _to_date_col("EffectiveDate", raw_audit.schema).alias("EffectiveDate"),
            pl.col("PreviousJobCode").cast(pl.String).alias("PreviousJobCode"),
            pl.col("JobCode").cast(pl.String).alias("JobCode"),
            pl.col("PreviousStatus").cast(pl.String).alias("PreviousStatus"),
            pl.col("Status").cast(pl.String).alias("Status"),
        )
        au_moves = (
            audit_norm.filter(
                (pl.col("EffectiveDate") > prior_fy_cutoff)
                & (pl.col("EffectiveDate") <= roster_date)
            )
            .with_columns(
                pl.when(
                    pl.col("PreviousJobCode").is_in(_ISS_JOB_CODES)
                    & pl.col("JobCode").is_in(_TM_JOB_CODES)
                )
                .then(pl.lit("ISS Transfer"))
                .when(
                    pl.col("PreviousJobCode").is_in(_ITM_JOB_CODES + _PDM_JOB_CODES)
                    & pl.col("JobCode").is_in(_CTM_JOB_CODES)
                )
                .then(pl.lit("Field-to-CTM Transfer"))
                .otherwise(pl.lit(None).cast(pl.String))
                .alias("EntryType")
            )
            .filter(pl.col("EntryType").is_not_null())
            .group_by("EE ID", "EntryType")
            .agg(pl.col("EffectiveDate").min().alias("TransferDate"))
        )

        same_team_progression = (
            (pl.col("PreviousJobCode").is_in(_ITM_JOB_CODES) & pl.col("JobCode").is_in(_ITM_JOB_CODES))
            | (pl.col("PreviousJobCode").is_in(_PDM_JOB_CODES) & pl.col("JobCode").is_in(_PDM_JOB_CODES))
            | (pl.col("PreviousJobCode").is_in(_CTM_JOB_CODES) & pl.col("JobCode").is_in(_CTM_JOB_CODES))
        )
        eligible_field_to_ctm = pl.col("PreviousJobCode").is_in(
            _ITM_JOB_CODES + _PDM_JOB_CODES
        ) & pl.col("JobCode").is_in(_CTM_JOB_CODES)

        ineligible_role_transfers = (
            audit_norm.filter(
                (pl.col("EffectiveDate") <= roster_date)
                & pl.col("PreviousJobCode").is_not_null()
                & pl.col("JobCode").is_not_null()
                & (pl.col("PreviousJobCode") != pl.col("JobCode"))
                & pl.col("JobCode").is_in(_TM_JOB_CODES)
                & ~pl.col("PreviousJobCode").is_in(_ISS_JOB_CODES)
                & ~same_team_progression
                & ~eligible_field_to_ctm
            )
            .select("EE ID", pl.lit(True).alias("_inelig_role_transfer"))
            .unique(subset=["EE ID"])
        )

        rehires = (
            audit_norm.filter(
                (pl.col("PreviousStatus") == "T")
                & (pl.col("Status") == "A")
                & (pl.col("EffectiveDate") <= roster_date)
            )
            .select("EE ID", pl.lit(True).alias("_is_rehire"))
            .unique(subset=["EE ID"])
        )
    else:
        au_moves = pl.DataFrame(
            schema={"EE ID": pl.String, "EntryType": pl.String, "TransferDate": pl.Date}
        )
        ineligible_role_transfers = pl.DataFrame(
            schema={"EE ID": pl.String, "_inelig_role_transfer": pl.Boolean}
        )
        rehires = pl.DataFrame(schema={"EE ID": pl.String, "_is_rehire": pl.Boolean})

    # Resolve eligible transfer entry per base participant (tt takes precedence over au)
    bp_keys = base_perf.select("EE ID", "RepType").unique()
    tt_matched = (
        bp_keys.join(tt_moves, on="EE ID", how="inner")
        .filter(
            (pl.col("EntryType") == "ISS Transfer")
            | ((pl.col("EntryType") == "Field-to-CTM Transfer") & (pl.col("RepType") == "Capital"))
        )
        .select(
            "EE ID",
            pl.col("EntryType").alias("_tt_type"),
            pl.col("TransferDate").alias("_tt_date"),
        )
        .unique(subset=["EE ID"], keep="first")
    )
    au_matched = (
        bp_keys.join(au_moves, on="EE ID", how="inner")
        .filter(
            (pl.col("EntryType") == "ISS Transfer")
            | ((pl.col("EntryType") == "Field-to-CTM Transfer") & (pl.col("RepType") == "Capital"))
        )
        .select(
            "EE ID",
            pl.col("EntryType").alias("_au_type"),
            pl.col("TransferDate").alias("_au_date"),
        )
        .unique(subset=["EE ID"], keep="first")
    )
    eligible_transfer_entry = (
        bp_keys.select("EE ID")
        .unique()
        .join(tt_matched, on="EE ID", how="left")
        .join(au_matched, on="EE ID", how="left")
        .with_columns(
            pl.coalesce(pl.col("_tt_type"), pl.col("_au_type")).alias("_ete_type"),
            pl.coalesce(pl.col("_tt_date"), pl.col("_au_date")).alias("_ete_date"),
        )
        .filter(pl.col("_ete_type").is_not_null())
        .select("EE ID", "_ete_type", "_ete_date")
    )

    # Period-scoped manual overrides
    if state.has_source("RookieOfTheYearOverrides"):
        raw_ov = state.source("RookieOfTheYearOverrides")
        if raw_ov.height > 0:
            overrides_fy = (
                raw_ov.filter(pl.col("FiscalYear").cast(pl.Int64) == current_fy)
                .select(
                    pl.col("EE ID").cast(pl.String).str.strip_chars().alias("EE ID"),
                    pl.col("OverrideAction").cast(pl.String).str.strip_chars().alias("_ov_action"),
                )
                .unique(subset=["EE ID"], keep="first")
            )
        else:
            overrides_fy = pl.DataFrame(schema={"EE ID": pl.String, "_ov_action": pl.String})
    else:
        overrides_fy = pl.DataFrame(schema={"EE ID": pl.String, "_ov_action": pl.String})

    # Assemble Rookie candidate pool
    ext_hire = pl.coalesce(pl.col("RosterHireDate"), pl.col("NewHireDate"))
    candidates = (
        base_perf.join(roster_hire_dates, on="EE ID", how="left")
        .join(nh_fallback, on="EE ID", how="left")
        .join(eligible_transfer_entry, on="EE ID", how="left")
        .join(ineligible_role_transfers, on="EE ID", how="left")
        .join(overrides_fy, on="EE ID", how="left")
        .filter(
            ~pl.col("EE ID").str.to_uppercase().str.contains("VACANT")
            & (
                pl.col("_ete_type").is_not_null()
                | (
                    (ext_hire > prior_fy_cutoff)
                    & (ext_hire <= roster_date)
                    & ~pl.col("_inelig_role_transfer").fill_null(False)
                )
                | (pl.col("_ov_action") == "INCLUDE")
            )
        )
        .with_columns(
            pl.when(pl.col("_ete_type").is_not_null())
            .then(pl.col("_ete_date"))
            .otherwise(ext_hire)
            .alias("RookieEntryDate"),
            pl.when(pl.col("_ete_type").is_not_null())
            .then(pl.col("_ete_type"))
            .when((pl.col("_ov_action") == "INCLUDE") & (ext_hire <= prior_fy_cutoff))
            .then(pl.lit("Manual Override"))
            .otherwise(pl.lit("New Hire"))
            .alias("EntryType"),
            pl.when(pl.col("RepType") == "Injectables")
            .then(pl.lit("ITM-ROY"))
            .when(pl.col("RepType") == "PDS")
            .then(pl.lit("PDM-ROY"))
            .when(pl.col("RepType") == "Capital")
            .then(pl.lit("CTM-ROY"))
            .otherwise(pl.col("RepType") + pl.lit("-ROY"))
            .alias("RankingGroup"),
        )
        .select(
            "TerritoryID",
            "EE ID",
            "RookieEntryDate",
            "EntryType",
            "RepType",
            "Hierarchy",
            "RankingGroup",
            "Volume",
            "Goal",
            "Attainment",
            "_ov_action",
        )
    )

    if candidates.height == 0:
        return state.register("ValidRookieOfTheYear", _empty_roy_frame())

    # -------------------------------------------------------------------------
    # 3. Eligibility Pipeline
    # -------------------------------------------------------------------------
    # Cumulative FY LOA >= 91 days (with S2 -> S1 carry-over via HistoricalLoa)
    loa_cols = [
        pl.col("EE ID").cast(pl.String),
        pl.col("LOA Start").cast(pl.Date),
        pl.col("FYLOADays").cast(pl.Float64),
        pl.col("DataPeriod").cast(pl.String),
    ]
    loa_frames = [state.get("ValidLoa").select(loa_cols)]
    if data_period.endswith("1") and state.has_source("HistoricalLoa"):
        prev_period = f"{int(data_period[:4]) - 1}S2"
        hist_loas = state.source("HistoricalLoa").filter(
            pl.col("DataPeriod").cast(pl.String) == prev_period
        )
        if hist_loas.height > 0:
            loa_frames.append(hist_loas.select(loa_cols))

    loa_sum = (
        pl.concat(loa_frames, how="vertical")
        .with_columns(
            pl.when(pl.col("DataPeriod") == data_period).then(0).otherwise(1).alias("_prio")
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

    # Current-FY post-cutoff territory transfers (9-month rule)
    post_cutoff_frames: list[pl.DataFrame] = []
    if valid_transfers.height > 0:
        post_cutoff_frames.append(
            valid_transfers.select(
                pl.col("EE ID").cast(pl.String).alias("EE ID"),
                _to_date_col("Transfer Date", valid_transfers.schema).alias("_tdate"),
            )
        )
    if raw_transfers.height > 0:
        post_cutoff_frames.append(
            raw_transfers.select(
                pl.col("EmpID").cast(pl.String).alias("EE ID"),
                _to_date_col("Transfer Date", raw_transfers.schema).alias("_tdate"),
            )
        )
    if post_cutoff_frames:
        post_cutoff_transfers = (
            pl.concat(post_cutoff_frames, how="vertical")
            .filter(
                (pl.col("_tdate") > current_fy_cutoff)
                & (pl.col("_tdate") >= fy_start)
                & (pl.col("_tdate") <= roster_date)
            )
            .select("EE ID", pl.lit(True).alias("_post_cutoff_transfer"))
            .unique(subset=["EE ID"])
        )
    else:
        post_cutoff_transfers = pl.DataFrame(
            schema={"EE ID": pl.String, "_post_cutoff_transfer": pl.Boolean}
        )

    # Terminations with Term Date <= roster_date
    raw_terms = state.source("Terminations") if state.has_source("Terminations") else pl.DataFrame()
    if raw_terms.height > 0:
        termed_by_snap = (
            raw_terms.select(
                pl.col("EmpID").cast(pl.String).alias("EE ID"),
                _to_date_col("Term Date", raw_terms.schema).alias("_term_date"),
            )
            .filter(pl.col("_term_date").is_not_null() & (pl.col("_term_date") <= roster_date))
            .select("EE ID", pl.lit(True).alias("_is_termed"))
            .unique(subset=["EE ID"])
        )
    else:
        termed_by_snap = pl.DataFrame(schema={"EE ID": pl.String, "_is_termed": pl.Boolean})

    final_elig = (
        candidates.join(rehires, on="EE ID", how="left")
        .join(loa_sum, on="EE ID", how="left")
        .join(post_cutoff_transfers, on="EE ID", how="left")
        .join(termed_by_snap, on="EE ID", how="left")
        .with_columns(
            pl.when(
                pl.col("EE ID").str.to_uppercase().str.contains("VACANT")
                | pl.col("RookieEntryDate").is_null()
            )
            .then(0)
            .when(
                (pl.col("RookieEntryDate") > prior_fy_cutoff)
                & (pl.col("RookieEntryDate") <= current_fy_cutoff)
            )
            .then(1)
            .otherwise(0)
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(pl.col("_is_rehire").fill_null(False))
            .then(0)
            .otherwise(pl.col("Eligibility"))
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(pl.col("TotalFYLOADays").fill_null(0.0) >= 91.0)
            .then(0)
            .otherwise(pl.col("Eligibility"))
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(pl.col("_post_cutoff_transfer").fill_null(False))
            .then(0)
            .otherwise(pl.col("Eligibility"))
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(pl.col("_is_termed").fill_null(False))
            .then(0)
            .otherwise(pl.col("Eligibility"))
            .alias("Eligibility")
        )
        .with_columns(
            pl.when(pl.col("_ov_action") == "EXCLUDE")
            .then(0)
            .when(pl.col("_ov_action") == "INCLUDE")
            .then(1)
            .otherwise(pl.col("Eligibility"))
            .cast(pl.Int32)
            .alias("Eligibility")
        )
        .select(
            "TerritoryID",
            "EE ID",
            "RookieEntryDate",
            "EntryType",
            "Eligibility",
            "RepType",
            "Hierarchy",
            "RankingGroup",
            "Volume",
            "Goal",
            "Attainment",
        )
    )

    # -------------------------------------------------------------------------
    # 4. Rookie-Only Ranking, Scoring, Tie-Breaking & Qualification
    # -------------------------------------------------------------------------
    eligible_geo = (
        final_elig.filter(pl.col("Eligibility") == 1)
        .group_by("TerritoryID", "RepType", "Hierarchy", "RankingGroup")
        .agg(
            pl.col("Volume").max().alias("Volume"),
            pl.col("Goal").max().alias("Goal"),
            pl.col("Attainment").max().alias("Attainment"),
        )
    )

    if eligible_geo.height > 0:
        ranked_geo = (
            eligible_geo.with_columns(
                pl.col("Volume")
                .rank(method="min", descending=True)
                .over("RankingGroup")
                .cast(pl.Int64)
                .alias("VolumeRank"),
                pl.col("Attainment")
                .rank(method="min", descending=True)
                .over("RankingGroup")
                .cast(pl.Int64)
                .alias("AttainmentRank"),
            )
            .with_columns(
                (
                    pl.col("VolumeRank").cast(pl.Float64) * cfg.pclub_volume_weight
                    + pl.col("AttainmentRank").cast(pl.Float64) * cfg.pclub_attainment_weight
                )
                .round(1)
                .alias("Score")
            )
            .with_columns(
                pl.struct(["Score", pl.col("Attainment").neg().alias("_neg_att")])
                .rank(method="min")
                .over("RankingGroup")
                .cast(pl.Int64)
                .alias("_general_rank"),
                pl.struct(["Score", pl.col("Volume").neg().alias("_neg_vol")])
                .rank(method="min")
                .over("RankingGroup")
                .cast(pl.Int64)
                .alias("_vol_tiebreak_rank"),
                pl.col("Score").min().over("RankingGroup").alias("_min_group_score"),
            )
            .with_columns(
                pl.when(
                    pl.lit(is_june_s1) & (pl.col("Score") == pl.col("_min_group_score"))
                )
                .then(pl.col("_vol_tiebreak_rank"))
                .otherwise(pl.col("_general_rank"))
                .alias("QualifyRank")
            )
            .select(
                "TerritoryID",
                "RepType",
                "Hierarchy",
                "RankingGroup",
                "VolumeRank",
                "AttainmentRank",
                "Score",
                "QualifyRank",
            )
        )
    else:
        ranked_geo = pl.DataFrame(
            schema={
                "TerritoryID": pl.String,
                "RepType": pl.String,
                "Hierarchy": pl.Int64,
                "RankingGroup": pl.String,
                "VolumeRank": pl.Int64,
                "AttainmentRank": pl.Int64,
                "Score": pl.Float64,
                "QualifyRank": pl.Int64,
            }
        )

    is_masked = (pl.col("Eligibility") == 0) | (
        pl.lit(not has_capital_data) & (pl.col("RankingGroup") == "CTM-ROY")
    )

    result = (
        final_elig.join(
            ranked_geo,
            on=["TerritoryID", "RepType", "Hierarchy", "RankingGroup"],
            how="left",
        )
        .with_columns(
            pl.lit(state.sales_date).alias("DataDate"),
            pl.lit(roster_date).alias("RosterDataDate"),
            pl.lit(data_period).alias("DataPeriod"),
            pl.when(is_masked).then(pl.lit(None).cast(pl.Int64)).otherwise(pl.col("VolumeRank")).alias("VolumeRank"),
            pl.when(is_masked).then(pl.lit(None).cast(pl.Int64)).otherwise(pl.col("AttainmentRank")).alias("AttainmentRank"),
            pl.when(is_masked).then(pl.lit(None).cast(pl.Float64)).otherwise(pl.col("Score")).alias("Score"),
            pl.when(is_masked).then(pl.lit(None).cast(pl.Int64)).otherwise(pl.col("QualifyRank")).alias("Rank"),
            pl.when(is_masked)
            .then(0)
            .when(pl.lit(is_june_s1))
            .then(
                pl.when((pl.col("QualifyRank") == 1) & (pl.col("Attainment") >= 1.0))
                .then(1)
                .otherwise(0)
            )
            .when(pl.col("QualifyRank") == 1)
            .then(1)
            .otherwise(0)
            .cast(pl.Int32)
            .alias("Qualify"),
        )
        .select(
            "DataDate",
            "RosterDataDate",
            "DataPeriod",
            "TerritoryID",
            "EE ID",
            "RookieEntryDate",
            "EntryType",
            "Eligibility",
            "RepType",
            "Hierarchy",
            "RankingGroup",
            "Volume",
            "Goal",
            "Attainment",
            "VolumeRank",
            "AttainmentRank",
            "Score",
            "Rank",
            "Qualify",
        )
    )

    return state.register("ValidRookieOfTheYear", result)
