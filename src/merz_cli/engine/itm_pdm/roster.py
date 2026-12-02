from datetime import date

import duckdb
import polars as pl


def processed_roster(
    db: duckdb.DuckDBPyConnection,
    roster_date: date,
    territory_hierarchy: int,
    region_hierarchy: int,
    area_hierarchy: int,
    nation_hierarchy: int,
    sales_forces: list[str],
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    # there is an extra territory in the roster 
    # it is an "Area Territory" managed by Neil Tompkin the Area manager
    # for IC purposes it is irrelevant
    neil_tompkin_area_territory = "LU1010001"
    roster = (
        db.table("SalesRoster").pl()
        .filter(pl.col("DataDate") == roster_date)
        .select(
            "DataDate", "TerritoryID", "TerritoryName", "TBM", "TBMID", 
            "TBMDateHired", "BusinessUnit", "RegionID", "RegionName", "RBM", 
            "RBMID", "Division", "DivisionName", "DBM", "DBMID", "ABM", "ABMID",
        )
        # filter out Niel Tompkin's "Area Territory" 
        .filter(
            (pl.col("BusinessUnit").is_in(sales_forces))
            & (pl.col("TerritoryID") != neil_tompkin_area_territory)
        )
    )

    # put heather banes into the roster
    # she hasnt been in ever since the territory collapsed 
    # and kathy habert and heather banes mirror
    heather_banes_id = "802734"
    heather_banes_terr = "LU1030410"
    if roster.filter(pl.col("TBMID") == heather_banes_id).height == 0:
        heather_banes_row = roster.filter(pl.col("TerritoryID") == heather_banes_terr)
        heather_banes_row[0, "TBM"] = "Heather Banes"
        heather_banes_row[0, "TBMID"] = heather_banes_id
        heather_banes_row[0, "TBMDateHired"] = '2022-03-21'
        roster = roster.vstack(heather_banes_row)
    
    # remove laguna beach territory starting august 31st
    # after august 31st laguna beach is not present in the roster
    laguna_beach_terr = "LU2020108"
    if roster_date >= date(2026, 8, 31):
        roster = roster.filter(pl.col("TerritoryID") != laguna_beach_terr)

    # get territories separate
    # Taryn Blair has null employee id, nothing from merz it
    taryn_blair_id = "803477"
    territories = (
        roster.with_columns(
            pl.lit(territory_hierarchy).alias("Hierarchy"),
            pl.when(pl.col("TBM").str.contains("Taryn") & pl.col("TBM").str.contains("Blair"))
                .then(pl.lit(taryn_blair_id))
                .otherwise(pl.col("TBMID"))
                .alias("TBMID"),
            pl.col("TBMDateHired").str.to_date("%Y-%m-%d"),
        )
        .rename({ "TBM": "FullName", "TBMID": "EE ID", "TBMDateHired": "HireDate", "BusinessUnit": "RepType" })
        .select("TerritoryID", "TerritoryName", "FullName", "EE ID", "HireDate", "RepType", "Hierarchy")
        .unique()
    )
    # write territories to db
    db.execute("CREATE OR REPLACE TABLE ValidTerritories AS SELECT * FROM territories;")

    # get regions separate
    regions = (
        roster.with_columns(
            pl.lit(region_hierarchy).alias("Hierarchy"),
            pl.lit(None).cast(date).alias("HireDate"),
        )
        .drop("TerritoryID", "TerritoryName")
        .rename({ "RegionID": "TerritoryID", "RegionName": "TerritoryName", "RBM": "FullName", 
                 "RBMID": "EE ID", "BusinessUnit": "RepType" })
        .select("TerritoryID", "TerritoryName", "FullName", "EE ID", "HireDate", "RepType", "Hierarchy")
        .unique()
    )
    # write regions to db
    db.execute("CREATE OR REPLACE TABLE ValidRegions AS SELECT * FROM regions;")

    # get areas separate
    areas = (
        roster.with_columns(
            pl.lit(area_hierarchy).alias("Hierarchy"),
            pl.lit(None).cast(date).alias("HireDate"),
        )
        .drop("TerritoryID", "TerritoryName")
        .rename({ "Division": "TerritoryID", "DivisionName": "TerritoryName", "DBM": "FullName", 
                 "DBMID": "EE ID", "BusinessUnit": "RepType" })
        .select("TerritoryID", "TerritoryName", "FullName", "EE ID", "HireDate", "RepType", "Hierarchy")
        .unique()
    )
    # write areas to db
    db.execute("CREATE OR REPLACE TABLE ValidAreas AS SELECT * FROM areas;")

    # get nation separate
    # only get Chris Van Dyk
    chris_vandyk_id = "803406"
    nation = (
        roster.with_columns(pl.lit("USHeadOfSales").alias("TerritoryID"))
        .with_columns(
            pl.lit("US Head of Sales").alias("TerritoryName"),
            pl.lit("-".join(sales_forces)).alias("RepType"),
            pl.lit(nation_hierarchy).alias("Hierarchy"),
            pl.lit(None).cast(date).alias("HireDate"),
        )
        .rename({ "ABM": "FullName", "ABMID": "EE ID" })
        .select("TerritoryID", "TerritoryName", "FullName", "EE ID", "HireDate", "RepType", "Hierarchy")
        .unique()
        .filter(pl.col("EE ID") == chris_vandyk_id)
    )
    # write nation to db
    db.execute("CREATE OR REPLACE TABLE ValidNation AS SELECT * FROM nation;")

    # combine the nation, areas, regoins, and territories
    roster = pl.concat([nation, areas, regions, territories], how="vertical")

    # Null and remove terminated employees
    terminations = (
        db.table("Terminations").pl()
        .select("EmpID", pl.lit(None).alias("FullName"), pl.lit(None).alias("EE ID"), pl.lit(None).alias("HireDate"))
    )
    roster = roster.update(
        other=terminations,
        left_on="EE ID",
        right_on="EmpID",
        how="left",
        include_nulls=True
    ).with_columns(
        pl.col("EE ID").fill_null(pl.col("TerritoryID").add("-VACANT"))
    )

    # write roster to database
    db.execute(
        "CREATE OR REPLACE TABLE ValidReportRoster AS \n"
        "SELECT * FROM roster;"
    )
    
    return territories, regions, areas, nation, roster
