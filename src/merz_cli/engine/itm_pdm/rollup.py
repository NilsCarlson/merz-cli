"""Shared Territory → Region → Area → Nation hierarchy rollup helpers."""

from __future__ import annotations

from collections.abc import Sequence

import polars as pl


def territory_to_region_id(col: str = "TerritoryID") -> pl.Expr:
    """Derive 9-char RegionID from a TerritoryID (first 7 chars + '00')."""
    return pl.col(col).str.slice(0, 7) + pl.lit("00")


def region_to_default_area_id(col: str = "TerritoryID") -> pl.Expr:
    """Derive default 9-char AreaID from a RegionID (first 5 chars + '0000')."""
    return pl.col(col).str.slice(0, 5) + pl.lit("0000")


def map_regions_to_areas(
    df: pl.DataFrame,
    rd_to_ad: pl.DataFrame,
    data_period: str,
    region_col: str = "TerritoryID",
    area_col: str = "AreaID",
) -> pl.DataFrame:
    """Map RegionIDs to AreaIDs using RDtoAD for data_period, with prefix fallback."""
    period_map = (
        rd_to_ad.filter(pl.col("DataPeriod") == data_period)
        .select(
            pl.col("RegionID").alias("_map_region_id"),
            pl.col("AreaID").alias("_map_area_id"),
        )
        .unique(subset=["_map_region_id"])
    )
    return (
        df.join(
            period_map,
            left_on=region_col,
            right_on="_map_region_id",
            how="left",
        )
        .with_columns(
            pl.coalesce(
                pl.col("_map_area_id"),
                region_to_default_area_id(region_col),
            ).alias(area_col)
        )
        .drop("_map_area_id")
    )


def area_avg_expr(
    col: str,
    fixed_divisors: dict[str, float],
    area_col: str = "AreaID",
    round_digits: int | None = 2,
) -> pl.Expr:
    """Average an area metric, applying fixed divisors (e.g. LU1030000 / 5)."""
    expr = pl.col(col).cast(pl.Float64).mean()
    for area_id, divisor in reversed(list(fixed_divisors.items())):
        expr = (
            pl.when(pl.col(area_col).first() == area_id)
            .then(pl.col(col).cast(pl.Float64).sum() / float(divisor))
            .otherwise(expr)
        )
    if round_digits is not None:
        expr = expr.round(round_digits)
    return expr.alias(col)


def rollup_territories_to_regions(
    df: pl.DataFrame,
    group_by: Sequence[str],
    sum_cols: Sequence[str],
    avg_mult_cols: Sequence[str],
    avg_plain_cols: Sequence[str] = (),
    region_multiplier: float = 1.42,
    territory_col: str = "TerritoryID",
    attainment_pair: tuple[str, str, int | None] | None = None,
    round_avg_mult: int | None = None,
) -> pl.DataFrame:
    """Roll territory-level metrics up to Region level.

    - `sum_cols`: collapsed via `max()` per `(territory_col, *group_by)` first so
      shared territories (e.g. LU1030410 with 2 reps) are counted once at 1.0x,
      then summed to Region.
    - `avg_mult_cols`: averaged across all rep rows in the region and multiplied
      by `region_multiplier`.
    - `avg_plain_cols`: averaged across all rep rows without multiplier.
    - `attainment_pair`: optional `(sales_col, goal_col, round_digits)` to compute Attainment.
    """
    with_region = df.with_columns(
        territory_to_region_id(territory_col).alias("_RegionID")
    )
    region_keys = ["_RegionID", *group_by]

    # Sum columns: take max per territory first so shared territories are never double-counted
    sum_df: pl.DataFrame | None = None
    if sum_cols:
        per_terr = with_region.group_by(["_RegionID", territory_col, *group_by]).agg(
            [pl.col(c).max().alias(c) for c in sum_cols]
        )
        sum_df = per_terr.group_by(region_keys).agg(
            [pl.col(c).sum().alias(c) for c in sum_cols]
        )

    # Avg columns: average across all rep rows in the region
    avg_aggs: list[pl.Expr] = []
    for col in avg_plain_cols:
        avg_aggs.append(pl.col(col).cast(pl.Float64).mean().alias(col))
    for col in avg_mult_cols:
        expr = pl.col(col).cast(pl.Float64).mean() * region_multiplier
        if round_avg_mult is not None:
            expr = expr.round(round_avg_mult)
        avg_aggs.append(expr.alias(col))

    avg_df: pl.DataFrame | None = None
    if avg_aggs:
        avg_df = with_region.group_by(region_keys).agg(avg_aggs)

    if sum_df is not None and avg_df is not None:
        result = sum_df.join(avg_df, on=region_keys, how="inner")
    elif sum_df is not None:
        result = sum_df
    elif avg_df is not None:
        result = avg_df
    else:
        result = with_region.select(region_keys).unique()

    result = result.rename({"_RegionID": territory_col})

    if attainment_pair is not None:
        sales_col, goal_col, digits = attainment_pair
        att = (
            pl.when(pl.col(goal_col) == 0)
            .then(0.0)
            .otherwise(pl.col(sales_col) / pl.col(goal_col))
        )
        if digits is not None:
            att = att.round(digits)
        result = result.with_columns(att.alias("Attainment"))

    return result


def rollup_regions_to_areas(
    df: pl.DataFrame,
    rd_to_ad: pl.DataFrame,
    data_period: str,
    group_by: Sequence[str],
    sum_cols: Sequence[str],
    avg_fixed_cols: Sequence[str],
    avg_plain_cols: Sequence[str] = (),
    fixed_divisors: dict[str, float] | None = None,
    territory_col: str = "TerritoryID",
    attainment_pair: tuple[str, str, int | None] | None = None,
    round_fixed: int | None = 2,
) -> pl.DataFrame:
    """Roll region-level metrics up to Area level using RDtoAD mapping."""
    divisors = fixed_divisors if fixed_divisors is not None else {"LU1030000": 5.0}
    mapped = map_regions_to_areas(
        df=df,
        rd_to_ad=rd_to_ad,
        data_period=data_period,
        region_col=territory_col,
        area_col="_AreaID",
    )

    aggs: list[pl.Expr] = []
    for col in sum_cols:
        aggs.append(pl.col(col).sum().alias(col))
    for col in avg_plain_cols:
        aggs.append(pl.col(col).cast(pl.Float64).mean().alias(col))
    for col in avg_fixed_cols:
        aggs.append(
            area_avg_expr(
                col,
                fixed_divisors=divisors,
                area_col="_AreaID",
                round_digits=round_fixed,
            )
        )

    result = (
        mapped.group_by(["_AreaID", *group_by])
        .agg(aggs)
        .rename({"_AreaID": territory_col})
    )

    if attainment_pair is not None:
        sales_col, goal_col, digits = attainment_pair
        att = (
            pl.when(pl.col(goal_col) == 0)
            .then(0.0)
            .otherwise(pl.col(sales_col) / pl.col(goal_col))
        )
        if digits is not None:
            att = att.round(digits)
        result = result.with_columns(att.alias("Attainment"))

    return result
