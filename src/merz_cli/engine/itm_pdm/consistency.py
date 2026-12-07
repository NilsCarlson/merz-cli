import polars as pl

from .state import PipelineState


def _prev_data_period(data_period: str) -> str:
    year = int(data_period[:4])
    sem = data_period[5]
    return f"{year - 1}S2" if sem == "1" else f"{year}S1"


def calculate_consistency(state: PipelineState) -> pl.DataFrame:
    """Assign current-semester consistency medals, multipliers, and bonuses."""
    curve = state.get("ValidCurvePayout")
    roster = state.get("ValidReportRoster")

    medals_cfg = state.source("ConsistencyMedal").filter(
        pl.col("DataPeriod") == state.data_period
    )

    # Match each territory's Attainment to the highest ConsistencyMedal.Min <= Attainment
    perf = curve.select(
        "TerritoryID", "RepType", "Hierarchy", "Attainment"
    ).with_row_index("_row_id")

    current_medal = (
        perf.join(medals_cfg.select("Medal", "Min"), how="cross")
        .filter(pl.col("Attainment") >= pl.col("Min"))
        .sort(["_row_id", "Min"], descending=[False, True])
        .unique(subset=["_row_id"], keep="first")
        .drop("_row_id", "Min")
    )

    # Attach EE ID from roster
    with_emp = (
        current_medal.join(
            roster.select("TerritoryID", "EE ID"),
            on="TerritoryID",
            how="left",
        )
        .select("TerritoryID", "EE ID", "RepType", "Hierarchy", "Attainment", "Medal")
        .unique()
    )

    # Look up prior-semester consistency snapshot if available in cache/DB
    prev_period = _prev_data_period(state.data_period)
    hist_table = (
        "HistoricalConsistency"
        if state.has_source("HistoricalConsistency")
        else ("ValidConsistency" if state.has_source("ValidConsistency") else None)
    )
    if hist_table is not None:
        hist = state.source(hist_table).filter(pl.col("DataPeriod") == prev_period)
        if hist.height > 0:
            max_date = hist["DataDate"].max()
            prev_perf = (
                hist.filter(pl.col("DataDate") == max_date)
                .with_columns(pl.col("EE ID").cast(pl.String))
                .select(
                    "EE ID",
                    "RepType",
                    "Hierarchy",
                    pl.col("Attainment").cast(pl.Float64).alias("AttainmentPrev"),
                    pl.col("Medal").alias("MedalPrev"),
                )
                .unique(subset=["EE ID", "RepType", "Hierarchy"])
            )
        else:
            prev_perf = None
    else:
        prev_perf = None

    if prev_perf is not None:
        with_prev = with_emp.join(
            prev_perf, on=["EE ID", "RepType", "Hierarchy"], how="left"
        )
    else:
        with_prev = with_emp.with_columns(
            pl.lit(None).cast(pl.Float64).alias("AttainmentPrev"),
            pl.lit(None).cast(pl.String).alias("MedalPrev"),
        )

    with_prev = with_prev.with_columns(
        pl.col("MedalPrev").fill_null("None").alias("_MedalA")
    )

    # Join ConsistencyMultiplier
    mult_cfg = state.source("ConsistencyMultiplier").filter(
        pl.col("DataPeriod") == state.data_period
    )
    result = with_prev.join(
        mult_cfg.select("MedalA", "MedalB", pl.col("Multiplier").cast(pl.Float64)),
        left_on=["_MedalA", "Medal"],
        right_on=["MedalA", "MedalB"],
        how="left",
    ).with_columns(pl.col("Multiplier").fill_null(1.0))

    # Join ConsistencyBonus (Platinum/Diamond bonuses)
    if state.has_source("ConsistencyBonus"):
        bonus_cfg = state.source("ConsistencyBonus").filter(
            pl.col("DataPeriod") == state.data_period
        )
        result = result.join(
            bonus_cfg.select("MedalA", "MedalB", pl.col("Bonus").cast(pl.Float64)),
            left_on=["_MedalA", "Medal"],
            right_on=["MedalA", "MedalB"],
            how="left",
        ).with_columns(pl.col("Bonus").fill_null(0.0))
    else:
        result = result.with_columns(pl.lit(0.0).alias("Bonus"))

    valid_consistency = result.with_columns(
        pl.lit(state.roster_date).alias("RosterDataDate"),
        pl.lit(state.sales_date).alias("DataDate"),
        pl.lit(state.data_period).alias("DataPeriod"),
    ).select(
        "RosterDataDate",
        "DataDate",
        "DataPeriod",
        "TerritoryID",
        "EE ID",
        "RepType",
        "Hierarchy",
        "Attainment",
        "AttainmentPrev",
        "Medal",
        "MedalPrev",
        "Multiplier",
        "Bonus",
    )

    return state.register("ValidConsistency", valid_consistency)
