import polars as pl


def run_etl_pipeline(current_data, previous_data, roster):
    """
    ETL Pipeline: capital-payout
    Generated from Flowfile
    """

    source_1 = current_data
    # source_1 = pl.scan_csv(
    #     "/home/nils/merz/db/capital/2026-09/DataFY2027.csv",
    #     separator=",",
    #     has_header=True,
    #     ignore_errors=False,
    #     encoding="utf8-lossy",
    #     skip_rows=0,
    # )

    source_2 = roster
    # source_2 = pl.scan_csv(
    #     "/home/nils/merz/db/capital/2026-09/Sales Roster.csv",
    #     separator=",",
    #     has_header=True,
    #     ignore_errors=False,
    #     encoding="utf8-lossy",
    #     skip_rows=0,
    # )

    source_3 = previous_data
    # source_3 = pl.scan_csv(
    #     "/home/nils/merz/db/capital/2026-09/DataFY2026.csv",
    #     separator=",",
    #     has_header=True,
    #     ignore_errors=False,
    #     encoding="utf8-lossy",
    #     skip_rows=0,
    # )

    source_4 = pl.LazyFrame(
        [
            ["1", "2", "3", "4"],
            ["44", "63", "35", "70"],
            ["5000", "5000", "5000", "5000"],
        ],
        schema=pl.Schema(
            [("Quarter", pl.Int64), ("Sale Count Goal", pl.Int64), ("Payout", pl.Int64)]
        ),
        strict=False,
    )

    source_5 = pl.LazyFrame(
        [["1", "2", "3", "4"], ["4", "9", "5", "10"], ["5000", "5000", "5000", "5000"]],
        schema=pl.Schema(
            [("Quarter", pl.Int64), ("Sale Count Goal", pl.Int64), ("Payout", pl.Int64)]
        ),
        strict=False,
    )

    # Custom Polars code: Format Date
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("Year-Mo").alias("Year-Mo Str"),
            pl.col("Catch-Up Month").alias("Catch-Up Month Str"),
        ).with_columns(
            pl.col("Year-Mo").str.to_date("%Y-%m"),
            pl.col("Catch-Up Month").str.to_date("%Y-%m"),
            # pl.col("Year-Mo").str.to_date("%b-%y"),
            # pl.col("Catch-Up Month").str.to_date("%b-%y"),
        )

    transformed_1 = transform(source_1)

    # Custom Polars code: Capital
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.filter(pl.col("BusinessUnit").eq("Capital"))

    transformed_2 = transform(source_2)

    # Custom Polars code: Format Date
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("Year-Mo").alias("Year-Mo Str"),
            pl.col("Catch-Up Month").alias("Catch-Up Month Str"),
        ).with_columns(
            pl.col("Year-Mo").str.to_date("%Y-%m"),
            pl.col("Catch-Up Month").str.to_date("%Y-%m"),
        )

    transformed_3 = transform(source_3)

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            # pl.col("Rate").cast(float),
            # pl.col("Merz Revenue").cast(float),
            # pl.col("UX Initial Revenue").cast(float),
            # pl.col("UX Catch-Up Revenue").cast(float),
            # pl.col("UPG Revenue").cast(float),
            # pl.col("Catch-Up UPG Revenue").cast(float),
            # pl.col("Count").cast(int),
            # pl.col("Rate")
            #     .str.replace("%", "", literal=True)
            #     .cast(float)
            #     .truediv(100),
            # pl.col("Merz Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("UX Initial Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("UX Catch-Up Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("UPG Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("Catch-Up UPG Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("Count").cast(int),
        )

    transformed_4 = transform(transformed_1)

    # Custom Polars code: CTMs Only
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.filter(~pl.col("TerritoryName").str.contains("CSS"))

    transformed_5 = transform(transformed_2)

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            # pl.col("Rate").cast(float),
            # pl.col("Merz Revenue").cast(float),
            # pl.col("UX Initial Revenue").cast(float),
            # pl.col("UX Catch-Up Revenue").cast(float),
            # pl.col("UPG Revenue").cast(float),
            # pl.col("Catch-Up UPG Revenue").cast(float),
            # pl.col("Count").cast(int),
            # pl.col("Rate")
            #     .str.replace("%", "", literal=True)
            #     .cast(float)
            #     .truediv(100),
            # pl.col("Merz Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("UX Initial Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("Catch-Up UX Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("UPG Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("Catch-Up UPG Revenue")
            #     .str.replace("$", "", literal=True)
            #     .str.replace(",", "", literal=True)
            #     .cast(float),
            # pl.col("Count").cast(int),
        )

    transformed_6 = transform(transformed_3)

    # Custom Polars code: Commission
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("UX Initial Revenue")
            .mul(pl.col("Rate"))
            .alias("UX Initial Commission"),
            pl.col("UPG Revenue").mul(pl.col("Rate")).alias("UPG Initial Commission"),
            pl.col("UX Catch-Up Revenue")
            .mul(pl.col("Rate"))
            .alias("UX CatchUp Commission"),
            pl.col("Catch-Up UPG Revenue")
            .mul(pl.col("Rate"))
            .alias("UPG CatchUp Commission"),
        )

    transformed_7 = transform(transformed_4)

    grouped_1 = (
        transformed_1.filter(pl.col("Year-Mo").is_not_null())
        .group_by(["Year-Mo"])
        .agg([])
    )

    # Custom Polars code: Commission
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("Catch-Up UX Revenue")
            .mul(pl.col("Rate"))
            .alias("UX CatchUp Commission"),
            pl.col("Catch-Up UPG Revenue")
            .mul(pl.col("Rate"))
            .alias("UPG CatchUp Commission"),
        )

    transformed_8 = transform(transformed_6)

    grouped_2 = transformed_7.group_by(["Catch-Up Month", "Region"]).agg(
        [
            pl.col("UX Catch-Up Revenue").sum().alias("UX Catch-Up Revenue"),
            pl.col("Catch-Up UPG Revenue").sum().alias("Catch-Up UPG Revenue"),
        ]
    )

    grouped_3 = transformed_7.group_by(["Year-Mo", "Region"]).agg(
        [
            pl.col("UX Initial Revenue").sum().alias("UX Initial Revenue"),
            pl.col("Merz Revenue").sum().alias("Merz Revenue"),
            pl.col("Count").sum().alias("Count"),
            pl.col("UPG Revenue").sum().alias("UPG Revenue"),
        ]
    )

    joined_1 = transformed_5.join(grouped_1, how="cross")

    deduped = transformed_5.drop(
        [
            "TerritoryID",
            "TerritoryName",
            "TBM",
            "TBMPhoneNumber",
            "TBMEmail",
            "RBMPhoneNumber",
            "RBMEmail",
            "BusinessUnit",
            "TBMID",
            "DateHired",
            "ABDEmail",
            "ABM",
            "Area",
            "AreaPhoneNumber",
            "CC1TBM",
            "CC1EmailAddress",
            "ReportCC",
            "ReportCC_inj",
            "ADUsername",
            "ADUsername_RD",
            "pkid",
            "pkid_varchar",
            "TBM2",
            "CC2TBM",
            "CC2EmailAddress",
            "CC3TBM",
            "CC3EmailAddress",
            "LOAIndicator",
            "SAPAccount",
        ]
    ).unique(keep="any")

    filtered_1 = (
        transformed_7.group_by(["Territory", "Emp ID", "Catch-Up Month"])
        .agg(
            [
                pl.col("UX Catch-Up Revenue").sum().alias("UX Catch-Up Revenue"),
                pl.col("Catch-Up UPG Revenue").sum().alias("Catch-Up UPG Revenue"),
                pl.col("UX CatchUp Commission").sum().alias("UX CatchUp Commission"),
                pl.col("UPG CatchUp Commission").sum().alias("UPG CatchUp Commission"),
            ]
        )
        .filter(pl.col("Catch-Up Month").is_not_null())
    )

    filtered_2 = (
        transformed_7.group_by(["Territory", "Emp ID", "Year-Mo"])
        .agg(
            [
                pl.col("UX Initial Revenue").sum().alias("UX Initial Revenue"),
                pl.col("UX Initial Commission").sum().alias("UX Initial Commission"),
                pl.col("Merz Revenue").sum().alias("Merz Revenue"),
                pl.col("Count").sum().alias("Count"),
                pl.col("UPG Revenue").sum().alias("UPG Revenue"),
                pl.col("UPG Initial Commission").sum().alias("UPG Initial Commission"),
            ]
        )
        .filter(pl.col("Year-Mo").is_not_null())
    )

    joined_2 = deduped.join(grouped_1, how="cross")

    filtered_3 = (
        transformed_8.group_by(["Territory", "Emp ID", "Catch-Up Month"])
        .agg(
            [
                pl.col("Catch-Up UPG Revenue").sum().alias("Catch-Up UPG Revenue"),
                pl.col("UX CatchUp Commission").sum().alias("UX CatchUp Commission"),
                pl.col("UPG CatchUp Commission").sum().alias("UPG CatchUp Commission"),
                pl.col("Catch-Up UX Revenue").sum().alias("Catch-Up UX Revenue_sum"),
            ]
        )
        .filter(pl.col("Catch-Up Month").is_not_null())
    )

    _join_19_right = filtered_2.drop(["Territory"])
    joined_3 = joined_1.join(
        _join_19_right,
        left_on=["Year-Mo", "TBMID"],
        right_on=["Year-Mo", "Emp ID"],
        how="left",
    )

    joined_4 = joined_2.join(
        grouped_3,
        left_on=["RegionID", "Year-Mo"],
        right_on=["Region", "Year-Mo"],
        how="left",
    )

    # Custom Polars code: Fill Null Revenue with 0
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.fill_null(0)

    transformed_9 = transform(joined_3)

    # Custom Polars code: Fill Nulls
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.fill_null(0)

    transformed_10 = transform(joined_4)

    _join_21_right = filtered_1.drop(["Territory"])
    joined_5 = transformed_9.join(
        _join_21_right,
        left_on=["TBMID", "Year-Mo"],
        right_on=["Emp ID", "Catch-Up Month"],
        how="left",
    )

    joined_6 = transformed_10.join(
        grouped_2,
        left_on=["RegionID", "Year-Mo"],
        right_on=["Region", "Catch-Up Month"],
        how="left",
    )

    # Custom Polars code: Fill Null Revenue with 0
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.fill_null(0)

    transformed_11 = transform(joined_5)

    # Custom Polars code: Fill Nulls
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.fill_null(0)

    transformed_12 = transform(joined_6)

    _join_30_right = filtered_3.drop(["Territory"]).rename(
        {
            "Catch-Up UPG Revenue": "PY Catch-Up UPG Revenue",
            "UX CatchUp Commission": "PY UX CatchUp Commission",
            "UPG CatchUp Commission": "PY UPG CatchUp Commission",
            "Catch-Up UX Revenue_sum": "PY Catch-Up UX Revenue",
        }
    )
    joined_7 = transformed_11.join(
        _join_30_right,
        left_on=["TBMID", "Year-Mo"],
        right_on=["Emp ID", "Catch-Up Month"],
        how="left",
    )

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.fill_null(0)

    transformed_13 = transform(joined_7)

    _join_47_left = transformed_5.drop(
        [
            "TerritoryName",
            "TBM",
            "TBMPhoneNumber",
            "TBMEmail",
            "RegionName",
            "RBM",
            "RBMPhoneNumber",
            "RBMEmail",
            "BusinessUnit",
            "DateHired",
            "ABDEmail",
            "ABM",
            "Area",
            "AreaPhoneNumber",
            "CC1TBM",
            "CC1EmailAddress",
            "ReportCC",
            "ReportCC_inj",
            "ADUsername",
            "ADUsername_RD",
            "pkid",
            "pkid_varchar",
            "TBM2",
            "CC2TBM",
            "CC2EmailAddress",
            "CC3TBM",
            "CC3EmailAddress",
            "LOAIndicator",
            "SAPAccount",
        ]
    )
    _join_47_right = transformed_13.drop(["TerritoryID"])
    joined_8 = _join_47_left.join(
        _join_47_right, left_on=["TBMID"], right_on=["TBMID"], how="inner"
    )

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return (
            input_df.with_columns(
                pl.col("UX Initial Revenue")
                .add(pl.col("UX Catch-Up Revenue"))
                .alias("UX IC Revenue"),
                pl.col("UPG Revenue")
                .add(pl.col("Catch-Up UPG Revenue"))
                .alias("UPG IC Revenue"),
            )
            .with_columns(
                pl.col("UX Initial Commission")
                .add(pl.col("UX CatchUp Commission"))
                .alias("UX Commission"),
                pl.col("UPG Initial Commission")
                .add(pl.col("UPG CatchUp Commission"))
                .alias("UPG Commission"),
            )
            .with_columns(
                pl.col("UX Commission")
                .add(pl.col("UPG Commission"))
                .add(pl.col("PY UX CatchUp Commission"))
                .add(pl.col("PY UPG CatchUp Commission"))
                .alias("Total Commission")
            )
        )

    transformed_14 = transform(transformed_13)

    grouped_4 = joined_8.group_by(["RegionID", "RBMID", "Year-Mo"]).agg(
        [
            pl.col("UX Initial Commission").sum().alias("UX Initial Commission"),
            pl.col("UX Initial Commission").mean().alias("Avg UX Initial Commission"),
            pl.col("UX CatchUp Commission").sum().alias("UX CatchUp Commission"),
            pl.col("UX CatchUp Commission").mean().alias("Avg UX CatchUp Commission"),
            pl.col("UPG CatchUp Commission").sum().alias("UPG CatchUp Commission"),
            pl.col("UPG CatchUp Commission").mean().alias("Avg UPG CatchUp Commission"),
            pl.col("PY UX CatchUp Commission").sum().alias("PY UX CatchUp Commission"),
            pl.col("PY UX CatchUp Commission")
            .mean()
            .alias("Avg PY UX CatchUp Commission"),
            pl.col("PY UPG CatchUp Commission")
            .sum()
            .alias("PY UPG CatchUp Commission"),
            pl.col("PY UPG CatchUp Commission")
            .mean()
            .alias("Avg PY UPG CatchUp Commission"),
            pl.col("UPG Initial Commission").sum().alias("UPG Initial Commission"),
            pl.col("UPG Initial Commission").mean().alias("Avg UPG Initial Commission"),
        ]
    )

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("Year-Mo").dt.offset_by("6mo").dt.quarter().alias("Fiscal Quarter")
        )

    transformed_15 = transform(transformed_14)

    _join_65_right = transformed_5.drop(
        [
            "RBMID",
            "LOAIndicator",
            "CC1TBM",
            "CC1EmailAddress",
            "CC3EmailAddress",
            "ABDEmail",
            "ADUsername",
            "ADUsername_RD",
            "TBM2",
            "RBMPhoneNumber",
            "ReportCC_inj",
            "TerritoryID",
            "CC3TBM",
            "ReportCC",
            "ABM",
            "BusinessUnit",
            "SAPAccount",
            "TBMPhoneNumber",
            "Area",
            "CC2EmailAddress",
            "AreaPhoneNumber",
            "pkid_varchar",
            "DateHired",
            "CC2TBM",
            "pkid",
            "RBMEmail",
            "TBMEmail",
        ]
    )
    joined_9 = transformed_14.join(
        _join_65_right, left_on=["TBMID"], right_on=["TBMID"], how="left"
    )

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("UPG Initial Commission")
            .add(pl.col("UX Initial Commission"))
            .add(pl.col("UX CatchUp Commission"))
            .add(pl.col("UPG CatchUp Commission"))
            .add(pl.col("PY UX CatchUp Commission"))
            .add(pl.col("PY UPG CatchUp Commission"))
            .alias("Total Team Commission"),
            pl.col("Avg UPG Initial Commission")
            .add(pl.col("Avg UX Initial Commission"))
            .add(pl.col("Avg UX CatchUp Commission"))
            .add(pl.col("Avg UPG CatchUp Commission"))
            .add(pl.col("Avg PY UX CatchUp Commission"))
            .add(pl.col("Avg PY UPG CatchUp Commission"))
            .alias("Avg Team Commission"),
        )

    transformed_16 = transform(grouped_4)

    grouped_5 = transformed_15.group_by(["TerritoryID", "TBMID", "Fiscal Quarter"]).agg(
        [
            pl.col("Count").sum().alias("Sale Count"),
        ]
    )

    ctm_commission = joined_9.select(
        [
            pl.col("RegionID"),
            pl.col("RegionName"),
            pl.col("TerritoryID"),
            pl.col("TerritoryName"),
            pl.col("TBM"),
            pl.col("TBMID"),
            pl.col("Year-Mo"),
            pl.col("Merz Revenue"),
            pl.col("UX Initial Revenue"),
            pl.col("UX Initial Commission"),
            pl.col("UPG Revenue"),
            pl.col("UPG Initial Commission"),
            pl.col("UX Catch-Up Revenue"),
            pl.col("UX CatchUp Commission"),
            pl.col("Catch-Up UPG Revenue"),
            pl.col("UPG CatchUp Commission"),
            pl.col("Count"),
            pl.col("UX IC Revenue"),
            pl.col("UPG IC Revenue"),
            pl.col("UX Commission"),
            pl.col("UPG Commission"),
            pl.col("PY Catch-Up UX Revenue"),
            pl.col("PY UX CatchUp Commission"),
            pl.col("PY Catch-Up UPG Revenue"),
            pl.col("PY UPG CatchUp Commission"),
            pl.col("Total Commission"),
        ]
    )

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("Avg Team Commission").mul(1.25).alias("RD Commission")
        )

    transformed_17 = transform(transformed_16)

    _join_52_right = source_5.rename({"Payout": "Quarter Achievement Target"})
    joined_10 = grouped_5.join(
        _join_52_right, left_on=["Fiscal Quarter"], right_on=["Quarter"], how="left"
    )

    _join_51_right = transformed_17.drop(
        [
            "RegionID",
            "UX Initial Commission",
            "Avg UX Initial Commission",
            "UX CatchUp Commission",
            "Avg UX CatchUp Commission",
            "UPG CatchUp Commission",
            "Avg UPG CatchUp Commission",
            "PY UX CatchUp Commission",
            "Avg PY UX CatchUp Commission",
            "PY UPG CatchUp Commission",
            "Avg PY UPG CatchUp Commission",
        ]
    )
    joined_11 = transformed_12.join(
        _join_51_right,
        left_on=["RBMID", "Year-Mo"],
        right_on=["RBMID", "Year-Mo"],
        how="inner",
    )

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("Quarter Achievement Target")
            .mul(pl.col("Sale Count").ge(pl.col("Sale Count Goal")))
            .alias("Quarter Achievement Payout")
        )

    transformed_18 = transform(joined_10)

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("Year-Mo").dt.offset_by("6mo").dt.quarter().alias("Fiscal Quarter")
        )

    rd_commission = transform(joined_11)

    _join_67_right = transformed_5.drop(
        [
            "RBMID",
            "LOAIndicator",
            "CC1TBM",
            "CC1EmailAddress",
            "CC3EmailAddress",
            "ABDEmail",
            "ADUsername",
            "ADUsername_RD",
            "TBM2",
            "RBMPhoneNumber",
            "ReportCC_inj",
            "TerritoryID",
            "CC3TBM",
            "ReportCC",
            "ABM",
            "BusinessUnit",
            "SAPAccount",
            "TBMPhoneNumber",
            "Area",
            "CC2EmailAddress",
            "AreaPhoneNumber",
            "pkid_varchar",
            "DateHired",
            "CC2TBM",
            "pkid",
            "RBMEmail",
            "TBMEmail",
        ]
    )
    joined_12 = transformed_18.join(
        _join_67_right, left_on=["TBMID"], right_on=["TBMID"], how="left"
    )

    grouped_6 = rd_commission.group_by(["RegionID", "RBMID", "Fiscal Quarter"]).agg(
        [
            pl.col("Count").sum().alias("Sale Count"),
        ]
    )

    ctm_quarter_achievement = joined_12.select(
        [
            pl.col("RegionID"),
            pl.col("RegionName"),
            pl.col("TerritoryID"),
            pl.col("TerritoryName"),
            pl.col("TBM"),
            pl.col("TBMID"),
            pl.col("Fiscal Quarter"),
            pl.col("Sale Count"),
            pl.col("Sale Count Goal"),
            pl.col("Quarter Achievement Target"),
            pl.col("Quarter Achievement Payout"),
        ]
    )

    _join_56_right = source_4.rename({"Payout": "Quarter Achievement Target"})
    joined_13 = grouped_6.join(
        _join_56_right, left_on=["Fiscal Quarter"], right_on=["Quarter"], how="inner"
    )

    # Custom Polars code
    # Each connected input arrives as one parameter (a Polars LazyFrame), in connection order.
    # Return the result. `pl` is available; imports are not allowed.
    def transform(input_df: pl.LazyFrame) -> pl.LazyFrame:
        return input_df.with_columns(
            pl.col("Quarter Achievement Target")
            .mul(pl.col("Sale Count").ge(pl.col("Sale Count Goal")))
            .alias("Quarter Achievement Payout")
        )

    transformed_19 = transform(joined_13)

    _join_63_right = deduped.drop(["RegionID"])
    joined_14 = transformed_19.join(
        _join_63_right, left_on=["RBMID"], right_on=["RBMID"], how="left"
    )

    rd_quarter_achievement = joined_14.select(
        [
            pl.col("RegionID"),
            pl.col("RegionName"),
            pl.col("RBM"),
            pl.col("RBMID"),
            pl.col("Fiscal Quarter"),
            pl.col("Sale Count"),
            pl.col("Sale Count Goal"),
            pl.col("Quarter Achievement Target"),
            pl.col("Quarter Achievement Payout"),
        ]
    )

    return {
        "CTM_Commission": ctm_commission.collect(),
        "CTM_Quarter_Achievement": ctm_quarter_achievement.collect(),
        "RD_Commission": rd_commission.collect(),
        "RD_Quarter_Achievement": rd_quarter_achievement.collect(),
    }


if __name__ == "__main__":
    pipeline_output = run_etl_pipeline()
