from datetime import date

import duckdb
import polars as pl


def adjusted_sales(
    db: duckdb.DuckDBPyConnection,
    sales_date: date,
    adjustments_date: date,
    sales_through: date,
    data_period: str,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    adjustments = (
        db.table("IC_SalesAdjustments").pl()
        .with_columns(pl.col("DateOfAdjustment").str.to_date("%Y-%m-%d"))
        .filter(
            (pl.col("DataDate") == adjustments_date)
            & (pl.col("DateOfAdjustment") <= sales_through)
        )
        .with_columns(
            pl.col("DataDate").alias("AdjustmentsDataDate"),
            pl.lit("adjustment-").add(pl.col("TerritoryID"))
                .add("-").add(pl.col("BrandName"))
                .add("-").add(pl.col("AdjustmentAmount").cast(str))
                .add("-").add(pl.col("DateOfAdjustment").dt.to_string("%Y-%m-%d"))
                .alias("UniqueKey"),
        )
        .rename({
            "BusinessUnit": "RepType", 
            "DateOfAdjustment": "Credit_Date", 
            "AdjustmentAmount": "Net_Value",
        })
        .select(
            "UniqueKey", "TerritoryID", "RepType", "Credit_Date", "Net_Value", 
            "BrandName", pl.lit(sales_date).alias("DataDate"), "AdjustmentsDataDate", 
            pl.lit(data_period).alias("DataPeriod")
        )
    )

    # TODO: add "Brand To Use" to sales column names list
    # TODO: in adjust_sales apply brand name logic
    #
    #       pl.when(pl.col("BrandName") == "Belotero")
    #           .then(pl.col("BrandName"))
    #           .otherwise(pl.col("Brand To Use"))
    #           .alias("BrandName")
    #

    breakpoint()
    sales = (
        db.table("HistoricalProductSales").pl()
        .with_columns(
            pl.col("Credit_Date").str.to_date("%Y-%m-%d"),
        )
        .filter(
            (pl.col("DataDate") == sales_date)
            & (pl.col("Credit_Date") <= sales_through)
        )
        .with_columns(
            pl.lit(adjustments_date).alias("AdjustmentsDataDate"),
            pl.lit(data_period).alias("DataPeriod"),
        )
    )

    adjusted = pl.concat([sales, adjustments], how="diagonal")
    assert adjusted.height == sales.height + adjustments.height, (
        "Sales Adjustments added to sales does not add up. "
        f"sales {sales.height}, adjustments {adjustments.height}, combined {adjusted.height}"
    )

    # apply pdm adjustments that came through for october payouts
    if data_period == "2026S2" and sales_through >= date(2026, 10, 1):
        oct_adj = (
            db.table("IC_SalesAdjustments_October_2026_11_20").pl()
            .with_columns(
                pl.lit("adjustment-").add(pl.col("TerritoryID"))
                    .add("-").add(pl.col("Product"))
                    .add("-").add(pl.col("Adjustments").cast(str))
                    .add("-").add(pl.col("Year-Mo"))
                    .alias("UniqueKey"),
                pl.lit("PDS").alias("RepType"),
                pl.col("Year-Mo").str.to_date("%Y-%m").alias("Credit_Date"),
                pl.lit(sales_date).alias("DataDate"), 
                pl.lit(adjustments_date).alias("AdjustmentsDataDate"), 
                pl.lit(data_period).alias("DataPeriod"),
            )
            .rename({"Adjustments": "Net_Value", "Product": "BrandName"})
            .select(
                "UniqueKey", "TerritoryID", "RepType", "Credit_Date", "Net_Value", 
                "BrandName", "DataDate", "AdjustmentsDataDate", "DataPeriod"
            )
        )
        adjusted = pl.concat([adjusted, oct_adj], how="diagonal")

    # clone hybrids separate sales
    sales_hybrid_separate = adjusted.clone()
    # save hybrids separate sales to db
    db.execute(
        "CREATE OR REPLACE TABLE ValidSalesAdjustedHybridsSeparate AS\n"
        "SELECT * FROM sales_hybrid_separate;"
    )

    # label hybrid territories as injectables
    hybrids = (
        db.sql("SELECT * FROM HybridTerritories;").pl()
        .filter(pl.col("DataPeriod") == data_period)
        .select("TerritoryID", "RepTypeInj")
        .rename({"RepTypeInj": "RepType"})
    )
    adjusted = adjusted.update(
        other=hybrids,
        left_on="TerritoryID",
        right_on="TerritoryID",
        how="left"
    )

    # save hybrids as injectables sales to db
    db.execute(
        "CREATE OR REPLACE TABLE ValidSalesAdjusted AS\n"
        "SELECT * FROM adjusted;"
    )

    return sales_hybrid_separate, adjusted
