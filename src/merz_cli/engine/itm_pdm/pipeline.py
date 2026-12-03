import argparse

import duckdb

from .draw_payout import calculate_draw_payout
from .eligibility import calculate_eligibility
from .goals import adjusted_goals
from .roster import processed_roster
from .sales import adjusted_sales


def execute_pipeline(
    db: duckdb.DuckDBPyConnection,
    args: argparse.Namespace,
    data_period: str,
):
    # apply goal adjustments for current dates 
    goals = adjusted_goals(db, args.roster_date, data_period)
    goals_adjusted_month_brand, goals_adjusted = goals
    # db.table("ValidGoalsAdjustedMonthBrand").show()
    # db.table("ValidGoalsAdjusted").show()

    # apply sales adjustments for current dates
    sales_adjusted_hybrid_sep, sales_adjusted = adjusted_sales(
        db=db,
        sales_date=args.sales_date,
        adjustments_date=args.adjustments_date,
        sales_through=args.roster_date,
        data_period=data_period,
    )
    # db.table("ValidSalesAdjustedHybridsSeparate").show()
    # db.table("ValidSalesAdjusted").show()

    # process roster for current dates and config
    h = args.ctx.config.hierarchy
    sfs = [x.value for x in args.ctx.config.sales_forces]
    rosters = processed_roster(
        db=db, 
        roster_date=args.roster_date, 
        territory_hierarchy=h.territory,
        region_hierarchy=h.region,
        area_hierarchy=h.area,
        nation_hierarchy=h.nation,
        sales_forces=sfs,
    )
    territories, regions, areas, nation, roster = rosters
    # db.table("ValidReportRoster").show()
    # db.table("ValidTerritories").show()
    # db.table("ValidRegions").show()
    # db.table("ValidAreas").show()
    # db.table("ValidNation").show()

    new_hires, loas, transfers = calculate_eligibility(
        db=db,
        roster_date=args.roster_date,
        data_period=data_period,
        territory_hierarchy=h.territory,
    )
    # db.table("ValidNewHire").show()
    # db.table("ValidLoa").show()
    # db.table("ValidTransfer").show()

    calculate_draw_payout(db)

    # TODO:
    # EXEC ProcessValidDrawPayout
    # EXEC ProcessValidCurvePayout
    # EXEC ProcessValidEligibilityCurvePayout
    # EXEC ProcessValidEligibilityDrawPayout
    # EXEC ProcessValidCatchUpClause
    # EXEC ProcessValidXeominKicker
    # EXEC ProcessValidConsistency 
    # EXEC ProcessValidPresidentsClub 
    # EXEC ProcessValidInlinePromotion
    # EXEC ProcessValidAnnualKicker 
    # EXEC ProcessValidSemester2Kicker
    # EXEC StatementValidPayoutFormat
    # PRINT 'ValidSp - TODO: presidents club format';
    # PRINT 'ValidSp - TODO: inline promotion format';
