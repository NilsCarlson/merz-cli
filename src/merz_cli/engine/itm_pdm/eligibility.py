from datetime import date

import duckdb
import polars as pl

from .utils import fiscal_year_start, semester_end_date, semester_start_date


def calculate_eligibility(
    db: duckdb.DuckDBPyConnection,
    roster_date: date,
    data_period: str,
    territory_hierarchy: int,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    # check if ValidReportRoster table exists
    table_exists_results = db.sql("SELECT 1 FROM information_schema.tables WHERE table_name = 'ValidReportRoster';").fetchall()
    if len(table_exists_results) == 0:
        print("MISSING TABLE: `ValidReportRoster` not in calc database")
        print("No eligibility calculated, need a roster to calculate eligibility")
        return (pl.DataFrame(), pl.DataFrame(), pl.DataFrame)

    semester_start = semester_start_date(roster_date)
    semester_end = semester_end_date(roster_date)
    semester_days = (semester_end - semester_start).days + 1

    # preprocess new hires
    new_hires = (
        db.table("NewHires").pl()
        .filter(pl.col("DataPeriod") == data_period)
        .rename({"Hire Date": "HireDate"})
        .with_columns(pl.col("EmpID").cast(str))
    )

    # update valid report roster with new hires
    # take date from new hires, default to report roster date
    new_hire_semester = (
        db.table("ValidReportRoster").pl()
        .update(
            other=new_hires.select("EmpID", "HireDate"),
            left_on="EE ID",
            right_on="EmpID",
            how="left",
        )
        # fill null hire dates with 1900-01-01
        # give them full eligibility, only reps with hire date will get new hire adjustment
        .with_columns(pl.col("HireDate").fill_null(date(1900, 1, 1)))
        .with_columns(
            # caclulate what month in the active semester the rep was hired
            # 0 if hire before the semester
            pl.when(pl.col("HireDate") > semester_start)
            .then(pl.col("HireDate").dt.month().mod(6))
            .otherwise(0)
            .alias("HireMonth")
        )
        .with_columns(
            # calculate the number of days worked by the rep
            # worked zero days if hired after the roster date or the semester 
            pl.when((pl.col("HireDate") > roster_date) | (pl.col("HireDate") > semester_end))
            .then(0)
            .when(pl.col("HireDate") > semester_start)
            .then(pl.lit(semester_end).sub("HireDate").dt.total_days().add(1))
            .otherwise(semester_days)
            .alias("DaysWorkedSemester"),
        )
        .with_columns(
            # TMs hired in the last 2 months of the semester do not get any pay
            pl.when((pl.col("Hierarchy") == territory_hierarchy) & (pl.col("HireMonth") >= 5))
            .then(0)
            .otherwise(pl.col("DaysWorkedSemester").truediv(semester_days))
            .alias("HireEligibilitySemester")
        )
    )
    # save new hires to database
    db.execute("CREATE OR REPLACE TABLE ValidNewHire AS SELECT * FROM new_hire_semester;")
    # db.table("ValidNewHire").order("DaysWorkedSemester").show()

    fy_start = fiscal_year_start(roster_date)
    loas = (
        db.table("Loas").pl()
        .with_columns(pl.col("LOA End").fill_null(roster_date))
        # keep fiscal year loas for pclub eligibility
        .filter(pl.col("LOA End") > fy_start)
    )
    fy_loas = (
        loas.with_columns(
            # if the start date is after the roster date 
            # they havent started loa yet so 0 days
            pl.when(pl.col("LOA Start") >= roster_date)
            .then(0)
            # 0 days if loa ended before the semester
            .when(pl.col("LOA End") <= semester_start)
            .then(0)
            # use the most recent date between semester start and 
            # loa start
            .otherwise(
                pl.col("LOA End")
                .sub(pl.max_horizontal(pl.col("LOA Start"), semester_start))
                .dt.total_days().add(1)
            ).alias("SemesterLOADays"),
            # loa days this fiscal year for pclub results
            pl.when(pl.col("LOA Start") > roster_date)
            .then(0)
            .otherwise(
                pl.col("LOA End")
                .sub(pl.max_horizontal(pl.col("LOA Start"), fy_start))
                .dt.total_days()
            ).alias("FYLOADays"),
        )
        .with_columns(
            # weeks on loa for pclub eligibility
            pl.col("FYLOADays").truediv(7).alias("FYLOAWeeks"),
        )
        .with_columns(
            pl.lit(semester_days).sub(pl.col("SemesterLOADays")).truediv(semester_days).alias("LOAEligibility")
        )
    )
    # db.table("Loas").show()
    db.execute("CREATE OR REPLACE TABLE ValidLoa AS SELECT * FROM fy_loas;")
    # print(loas)


    transfers = (
        db.table("Transfers").pl()
        .filter(pl.col("Transfer Date") > semester_start)
    )
    semester_transfers = (
        transfers.with_columns(
            # calculate number of days active in each territory
            pl.when(pl.col("Transfer Date") > roster_date)
            .then(0)
            .otherwise(pl.lit(roster_date).sub(pl.col("Transfer Date")).dt.total_days().add(1))
            .alias("NewTerritoryDays"),
            pl.when(pl.col("Transfer Date") > roster_date)
            .then(0)
            .otherwise(pl.col("Transfer Date").sub(semester_start).dt.total_days().add(1))
            .alias("OldTerritoryDays"),
        )
        .with_columns(
            pl.col("NewTerritoryDays").truediv(semester_days).alias("NewTerritoryEligibility"),
            pl.col("OldTerritoryDays").truediv(semester_days).alias("OldTerritoryEligibility"),
        )
    )
    # db.table("Transfers").show()
    db.execute("CREATE OR REPLACE TABLE ValidTransfer AS SELECT * FROM semester_transfers;")
    # print(transfers)

    return new_hire_semester, fy_loas, semester_transfers
