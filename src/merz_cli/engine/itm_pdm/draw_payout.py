import duckdb


def calculate_draw_payout(db: duckdb.DuckDBPyConnection):
    sales = (
        db.table("ValidSalesAdjusted").pl()
        # .with_columns(
        #     pl.when(pl.col("BrandName") == "Belotero")
        #     .then(pl.col("BrandName"))
        # )
        .select(
            "TerritoryID", 
            "Credit_Date", 
            "BrandName", 
            "Net_Value"
        )
    )
    db.execute("CREATE OR REPLACE TABLE ValidDrawPayout AS SELECT * FROM sales;")
    db.table("ValidDrawPayout").show()
    # db.table("ValidSalesAdjusted").show()
