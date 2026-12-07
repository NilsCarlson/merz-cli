from datetime import date, timedelta

import polars as pl

from .overrides import apply_loa_overrides, apply_transfer_overrides
from .state import PipelineState


def _calculate_new_hires(state: PipelineState) -> pl.DataFrame:
    semester_start = state.semester_start
    semester_end = state.semester_end
    semester_days = state.semester_days
    territory_hierarchy = state.config.hierarchy.territory

    new_hires = (
        state.source("NewHires")
        .filter(pl.col("DataPeriod") == state.data_period)
        .select(
            pl.col("EmpID").cast(str).alias("EmpID"),
            pl.col("Hire Date").alias("HireDate"),
        )
    )

    new_hire_df = (
        state.get("ValidReportRoster")
        .update(
            other=new_hires,
            left_on="EE ID",
            right_on="EmpID",
            how="left",
        )
        .with_columns(
            pl.col("HireDate").fill_null(date(1900, 1, 1)),
            pl.lit(semester_days).alias("PlanPeriodDays"),
        )
        .with_columns(
            # Month within active semester (1-6), 0 if hired before semester
            pl.when(pl.col("HireDate") >= semester_start)
            .then(pl.col("HireDate").dt.month().sub(1).mod(6).add(1))
            .otherwise(0)
            .alias("HireMonth"),
            # Days worked in the semester
            pl.when(
                (pl.col("HireDate") > state.roster_date)
                | (pl.col("HireDate") > semester_end)
            )
            .then(0)
            .when(pl.col("HireDate") >= semester_start)
            .then((pl.lit(semester_end) - pl.col("HireDate")).dt.total_days() + 1)
            .otherwise(semester_days)
            .alias("DaysWorked"),
        )
        .with_columns(
            (pl.col("DaysWorked").cast(pl.Float64) / float(semester_days)).alias(
                "HireProration"
            )
        )
        .with_columns(
            # TMs hired in the last 2 months of the semester receive 0 eligibility
            pl.when(
                (pl.col("Hierarchy") == territory_hierarchy)
                & (pl.col("HireMonth") >= 5)
            )
            .then(0.0)
            .otherwise(pl.col("HireProration"))
            .round(4)
            .alias("HireEligibility")
        )
    )

    return state.register("ValidNewHire", new_hire_df)


def _calculate_loas(state: PipelineState) -> pl.DataFrame:
    semester_start = state.semester_start
    semester_end = state.semester_end
    semester_days = state.semester_days
    fy_start = state.fy_start
    fy_end = state.fy_end
    cfg = state.config.itm_pdm

    loas = apply_loa_overrides(
        state.source("Loas"),
        data_period=state.data_period,
        plan_period_start=semester_start,
        plan_period_end=semester_end,
    )

    loa_df = (
        loas.with_columns(
            pl.col("TMID").cast(str).alias("EE ID"),
            pl.col("TM Name").alias("FullName"),
            pl.col("LOA End").fill_null(state.roster_date).alias("LOA End"),
        )
        .with_columns(
            ((pl.col("LOA End") - pl.col("LOA Start")).dt.total_days() + 1).alias(
                "FullLOADays"
            ),
            pl.max_horizontal(pl.col("LOA Start"), pl.lit(semester_start)).alias(
                "PeriodLOAStart"
            ),
            pl.max_horizontal(
                pl.min_horizontal(pl.col("LOA End"), pl.lit(semester_end)),
                pl.lit(semester_start),
            ).alias("PeriodLOAEnd"),
            pl.max_horizontal(pl.col("LOA Start"), pl.lit(fy_start)).alias(
                "FYLOAStart"
            ),
            pl.max_horizontal(
                pl.min_horizontal(pl.col("LOA End"), pl.lit(fy_end)),
                pl.lit(fy_start),
            ).alias("FYLOAEnd"),
        )
        .with_columns(
            pl.when(pl.col("PeriodLOAStart") >= pl.col("PeriodLOAEnd"))
            .then(0)
            .otherwise(
                (pl.col("PeriodLOAEnd") - pl.col("PeriodLOAStart")).dt.total_days() + 1
            )
            .alias("LOADays"),
            pl.when(pl.col("FYLOAStart") >= pl.col("FYLOAEnd"))
            .then(0)
            .otherwise((pl.col("FYLOAEnd") - pl.col("FYLOAStart")).dt.total_days() + 1)
            .alias("FYLOADays"),
        )
        .with_columns(
            (pl.col("FYLOADays").cast(pl.Float64) / 7.0).alias("FYLOAWeeks"),
            pl.when(pl.col("LOADays") >= cfg.loa_region_kicker_days)
            .then(1)
            .otherwise(0)
            .alias("MoreThan30"),
            (pl.col("LOADays").cast(pl.Float64) / float(semester_days))
            .round(4)
            .alias("LOAProration"),
            (1.0 - (pl.col("LOADays").cast(pl.Float64) / float(semester_days)))
            .round(4)
            .alias("LOAEligibility"),
            pl.when(pl.col("LOA Stipend Eligible") == "Y")
            .then(
                (pl.col("LOADays").cast(pl.Float64) / 30.0) * cfg.loa_monthly_stipend
            )
            .otherwise(0.0)
            .alias("Stipend"),
            pl.lit(state.data_period).alias("DataPeriod"),
        )
        .select(
            "EE ID",
            "FullName",
            "LOA Start",
            "LOA End",
            "LOA Stipend Eligible",
            "FullLOADays",
            "PeriodLOAStart",
            "PeriodLOAEnd",
            "FYLOAStart",
            "FYLOAEnd",
            "LOADays",
            "FYLOADays",
            "FYLOAWeeks",
            "MoreThan30",
            "LOAProration",
            "LOAEligibility",
            "Stipend",
            "DataPeriod",
        )
    )

    return state.register("ValidLoa", loa_df)


def _calculate_transfers(
    state: PipelineState,
    new_hires: pl.DataFrame,
    loas: pl.DataFrame,
) -> pl.DataFrame:
    semester_start = state.semester_start
    semester_end = state.semester_end
    semester_days = state.semester_days

    transfers = (
        state.source("Transfers")
        .filter(
            (pl.col("DataPeriod") == state.data_period)
            & (pl.col("Transfer Date") >= semester_start)
            & (pl.col("Transfer Date") <= semester_end)
        )
        .with_columns(
            pl.when(pl.col("Transfer Date") < semester_start)
            .then(pl.lit(semester_start))
            .when(pl.col("Transfer Date") > semester_end)
            .then(pl.lit(semester_end + timedelta(days=1)))
            .otherwise(pl.col("Transfer Date"))
            .alias("PeriodTransferDate")
        )
    )

    transfers = apply_transfer_overrides(transfers, state.data_period)

    nh_dates = new_hires.select(
        pl.col("EE ID").alias("_nh_id"),
        pl.col("HireDate").alias("_HireDate"),
    ).unique(subset=["_nh_id"])

    loa_dates = loas.select(
        pl.col("EE ID").alias("_loa_id"),
        pl.col("PeriodLOAStart").alias("LOAStart"),
        pl.col("PeriodLOAEnd").alias("LOAEnd"),
    ).unique(subset=["_loa_id"])

    transfer_df = (
        transfers.join(nh_dates, left_on="EmpID", right_on="_nh_id", how="left")
        .with_columns(
            pl.when(pl.col("_HireDate") > semester_start)
            .then(pl.col("_HireDate"))
            .otherwise(pl.lit(semester_start))
            .alias("PeriodStartDate")
        )
        .join(loa_dates, left_on="EmpID", right_on="_loa_id", how="left")
        .with_columns(
            (pl.col("PeriodTransferDate") - pl.col("PeriodStartDate"))
            .dt.total_days()
            .alias("OldTransferDays"),
            (pl.lit(semester_end) - pl.col("PeriodTransferDate"))
            .dt.total_days()
            .add(1)
            .alias("NewTransferDays"),
            pl.when(pl.col("LOAStart").is_null())
            .then(0)
            .otherwise(
                pl.max_horizontal(
                    pl.lit(0),
                    (
                        pl.min_horizontal(
                            pl.col("PeriodTransferDate"), pl.col("LOAEnd")
                        )
                        - pl.col("LOAStart")
                    ).dt.total_days(),
                )
            )
            .alias("OldLOADays"),
            pl.when(pl.col("LOAEnd").is_null())
            .then(0)
            .otherwise(
                pl.max_horizontal(
                    pl.lit(0),
                    (
                        pl.min_horizontal(pl.col("LOAEnd"), pl.lit(semester_end))
                        - pl.col("PeriodTransferDate")
                    )
                    .dt.total_days()
                    .add(1),
                )
            )
            .alias("NewLOADays"),
        )
        .with_columns(
            (pl.col("OldTransferDays") - pl.col("OldLOADays")).alias("OldDays"),
            (pl.col("NewTransferDays") - pl.col("NewLOADays")).alias("NewDays"),
        )
        .with_columns(
            (pl.col("NewDays").cast(pl.Float64) / float(semester_days))
            .round(3)
            .alias("NewEligibility"),
            (pl.col("OldDays").cast(pl.Float64) / float(semester_days))
            .round(3)
            .alias("OldEligibility"),
        )
        .select(
            pl.col("EmpID").alias("EE ID"),
            pl.col("Name").alias("FullName"),
            pl.col("Transfer Date"),
            pl.col("Action"),
            pl.col("PeriodTransferDate"),
            pl.col("NewDays"),
            pl.col("New Territory ID").alias("NewTerritoryID"),
            pl.col("NewEligibility"),
            pl.col("Old Territory ID").alias("OldTerritoryID"),
            pl.col("OldEligibility"),
            pl.col("DataPeriod"),
        )
    )

    return state.register("ValidTransfer", transfer_df)


def _calculate_full_eligibility(
    state: PipelineState,
    new_hires: pl.DataFrame,
    loas: pl.DataFrame,
    transfers: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    roster = state.get("ValidReportRoster")

    loa_lookup = loas.select(
        pl.col("EE ID"),
        pl.col("LOAEligibility"),
    ).unique(subset=["EE ID"])

    loa_elig = new_hires.join(loa_lookup, on="EE ID", how="left").with_columns(
        pl.col("LOAEligibility").fill_null(1.0)
    )

    active_transfers = transfers.filter(pl.col("Transfer Date") >= state.semester_start)

    # Transfer old territory rows
    transfer_old = (
        loa_elig.join(
            active_transfers.select(
                pl.col("EE ID").alias("_t_ee_id"),
                pl.col("FullName").alias("_t_name"),
                pl.col("OldTerritoryID"),
                pl.col("OldEligibility").alias("TransferEligibility"),
            ),
            left_on="TerritoryID",
            right_on="OldTerritoryID",
            how="inner",
        )
        .select(
            "DataDate",
            "TerritoryID",
            "TerritoryName",
            (pl.lit("OLD TERRITORY - ") + pl.col("_t_name")).alias("FullName"),
            pl.col("_t_ee_id").alias("EE ID"),
            "RepType",
            "Hierarchy",
            "TransferEligibility",
        )
    )

    # Transfer new territory rows
    transfer_new = (
        loa_elig.join(
            active_transfers.select(
                pl.col("EE ID").alias("_t_ee_id"),
                pl.col("FullName").alias("_t_name"),
                pl.col("NewTerritoryID"),
                pl.col("NewEligibility").alias("TransferEligibility"),
            ),
            left_on="TerritoryID",
            right_on="NewTerritoryID",
            how="inner",
        )
        .select(
            "DataDate",
            "TerritoryID",
            "TerritoryName",
            pl.col("_t_name").alias("FullName"),
            pl.col("_t_ee_id").alias("EE ID"),
            "RepType",
            "Hierarchy",
            "TransferEligibility",
        )
    )

    transfers_stacked = pl.concat([transfer_old, transfer_new], how="vertical").unique()

    nh_lookup = new_hires.select(
        "EE ID", "HireDate", "HireMonth", "HireEligibility"
    ).unique(subset=["EE ID"])

    transfer_reps_elig = (
        transfers_stacked.join(nh_lookup, on="EE ID", how="left")
        .join(loa_lookup, on="EE ID", how="left")
        .with_columns(
            pl.col("LOAEligibility").fill_null(1.0),
            pl.col("TransferEligibility").round(3).alias("Eligibility"),
        )
        .select(
            "DataDate",
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
            "HireMonth",
            "HireEligibility",
            "LOAEligibility",
            "TransferEligibility",
            "Eligibility",
        )
    )

    transfer_ee_ids = transfer_reps_elig.select("EE ID").unique()

    non_transfer_reps_elig = (
        loa_elig.join(transfer_ee_ids, on="EE ID", how="anti")
        .join(roster.select("EE ID").unique(), on="EE ID", how="inner")
        .with_columns(
            pl.lit(1.0).alias("TransferEligibility"),
            pl.when(pl.col("EE ID").str.contains("VACANT"))
            .then(0.0)
            .otherwise(
                (pl.col("HireEligibility") * pl.col("LOAEligibility")).round(3)
            )
            .alias("Eligibility"),
        )
        .select(
            "DataDate",
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
            "HireMonth",
            "HireEligibility",
            "LOAEligibility",
            "TransferEligibility",
            "Eligibility",
        )
    )

    elig_transfers_separate = (
        pl.concat([non_transfer_reps_elig, transfer_reps_elig], how="vertical")
        .unique()
        .with_columns(pl.lit(state.data_period).alias("DataPeriod"))
        .select(
            "DataPeriod",
            "DataDate",
            "TerritoryID",
            "TerritoryName",
            "FullName",
            "EE ID",
            "HireDate",
            "RepType",
            "Hierarchy",
            "HireMonth",
            "HireEligibility",
            "LOAEligibility",
            "TransferEligibility",
            "Eligibility",
        )
    )
    state.register("ValidFullEligibilityTransfersSeparate", elig_transfers_separate)

    full_elig = (
        elig_transfers_separate.group_by("EE ID")
        .agg(
            pl.col("FullName").min().alias("FullName"),
            pl.col("HireDate").max().alias("HireDate"),
            pl.col("HireEligibility").mean().round(4).alias("HireEligibility"),
            pl.col("LOAEligibility").mean().round(4).alias("LOAEligibility"),
            pl.when(pl.col("TransferEligibility").mean() < 1.0)
            .then(1)
            .otherwise(0)
            .alias("DidTransfer"),
            pl.col("Eligibility").sum().round(4).alias("Eligibility"),
        )
        .with_columns(
            pl.lit(state.data_period).alias("DataPeriod"),
            pl.lit(state.roster_date).alias("DataDate"),
        )
        .select(
            "DataPeriod",
            "DataDate",
            "FullName",
            "EE ID",
            "HireDate",
            "HireEligibility",
            "LOAEligibility",
            "DidTransfer",
            "Eligibility",
        )
    )
    state.register("ValidFullEligibility", full_elig)

    return elig_transfers_separate, full_elig


def calculate_eligibility(
    state: PipelineState,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Calculate New Hire, LOA, Transfer, and Combined Eligibility tables."""
    new_hires = _calculate_new_hires(state)
    loas = _calculate_loas(state)
    transfers = _calculate_transfers(state, new_hires, loas)
    elig_transfers_sep, full_elig = _calculate_full_eligibility(
        state, new_hires, loas, transfers
    )
    return new_hires, loas, transfers, elig_transfers_sep, full_elig
