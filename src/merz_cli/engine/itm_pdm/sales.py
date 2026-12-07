import polars as pl

from .overrides import apply_sales_overrides
from .state import PipelineState


def adjusted_sales(state: PipelineState) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Combine historical product sales with adjustments and map hybrid territories."""
    raw_adj = state.source("IC_SalesAdjustments")
    if "DataDate" not in raw_adj.columns:
        raw_adj = raw_adj.with_columns(pl.lit(state.adjustments_date).alias("DataDate"))
    if raw_adj.schema.get("DateOfAdjustment") == pl.String:
        raw_adj = raw_adj.with_columns(
            pl.col("DateOfAdjustment").str.to_date("%Y-%m-%d")
        )

    adjustments = (
        raw_adj.filter(
            (pl.col("DataDate") == state.adjustments_date)
            & (pl.col("DateOfAdjustment") <= state.sales_through)
        )
        .with_columns(
            pl.col("DataDate").alias("AdjustmentsDataDate"),
            pl.lit("adjustment-")
            .add(pl.col("TerritoryID"))
            .add("-")
            .add(pl.col("BrandName"))
            .add("-")
            .add(pl.col("AdjustmentAmount").cast(str))
            .add("-")
            .add(pl.col("DateOfAdjustment").dt.to_string("%Y-%m-%d"))
            .alias("UniqueKey"),
        )
        .rename(
            {
                "BusinessUnit": "RepType",
                "DateOfAdjustment": "Credit_Date",
                "AdjustmentAmount": "Net_Value",
            }
        )
        .select(
            "UniqueKey",
            "TerritoryID",
            "RepType",
            "Credit_Date",
            "Net_Value",
            "BrandName",
            pl.lit(state.sales_date).alias("DataDate"),
            "AdjustmentsDataDate",
            pl.lit(state.data_period).alias("DataPeriod"),
        )
    )

    sales = state.source("HistoricalProductSales")
    if "DataDate" not in sales.columns:
        sales = sales.with_columns(pl.lit(state.sales_date).alias("DataDate"))

    # Apply Belotero / Brand To Use mapping when Brand To Use column is present
    if "Brand To Use" in sales.columns:
        sales = sales.with_columns(
            pl.when(pl.col("BrandName") == "Belotero")
            .then(pl.col("BrandName"))
            .otherwise(pl.col("Brand To Use"))
            .alias("BrandName")
        )

    # Parse Credit_Date if stored as string
    if sales.schema.get("Credit_Date") == pl.String:
        sales = sales.with_columns(pl.col("Credit_Date").str.to_date("%Y-%m-%d"))

    sales = sales.filter(
        (pl.col("DataDate") == state.sales_date)
        & (pl.col("Credit_Date") <= state.sales_through)
    ).with_columns(
        pl.lit(state.adjustments_date).alias("AdjustmentsDataDate"),
        pl.lit(state.data_period).alias("DataPeriod"),
    )

    adjusted = pl.concat([sales, adjustments], how="diagonal")
    assert adjusted.height == sales.height + adjustments.height, (
        "Sales Adjustments added to sales does not add up. "
        f"sales {sales.height}, adjustments {adjustments.height}, combined {adjusted.height}"
    )

    adjusted = apply_sales_overrides(adjusted, state)

    sales_hybrid_separate = adjusted.clone()
    state.register("ValidSalesAdjustedHybridsSeparate", sales_hybrid_separate)

    # Label hybrid territories as Injectables
    hybrids = (
        state.source("HybridTerritories")
        .filter(pl.col("DataPeriod") == state.data_period)
        .select("TerritoryID", pl.col("RepTypeInj").alias("RepType"))
    )
    adjusted = adjusted.update(
        other=hybrids,
        left_on="TerritoryID",
        right_on="TerritoryID",
        how="left",
    )
    state.register("ValidSalesAdjusted", adjusted)

    return sales_hybrid_separate, adjusted
