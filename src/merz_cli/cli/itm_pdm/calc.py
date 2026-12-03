import argparse
from datetime import date

from merz_cli.cache import CACHE_DIR
from merz_cli.engine.itm_pdm import db_add_sources, get_db
from merz_cli.engine.itm_pdm.eligibility import calculate_eligibility
from merz_cli.engine.itm_pdm.goals import adjusted_goals
from merz_cli.engine.itm_pdm.roster import processed_roster
from merz_cli.engine.itm_pdm.sales import adjusted_sales
from merz_cli.engine.itm_pdm.utils import parse_data_period


def build_sources(args: argparse.Namespace) -> dict:
    db_tables = {}

    # add SFTP files to sources
    for f in args.config.files:
        data_date = getattr(args, f.data_date_type, None)
        assert data_date is not None, (
            f"NULL DATE: the date for {f.table_name} does not exist"
        )

        fname = f.pattern.format(date=data_date.strftime("%Y%m%d"))
        db_tables[f.table_name] = CACHE_DIR.joinpath(fname).with_suffix(".parquet")

    # add defined data sources to sources
    for source in args.config.source_data:
        fp = CACHE_DIR.joinpath(source.table_name).with_suffix(".parquet")
        db_tables[source.table_name] = fp

    return db_tables


def run_calc(args: argparse.Namespace) -> None:
    db_source_tables = build_sources(args)
    db = db_add_sources(get_db(), db_source_tables)

    data_period = parse_data_period(args.roster_date)

    # apply goal adjustments for current dates 
    goals = adjusted_goals(db, args.roster_date, data_period)
    goals_adjusted_month_brand, goals_adjusted = goals
    # db.table("ValidGoalsAdjustedMonthBrand").show()
    # db.table("ValidGoalsAdjusted").show()

    # apply sales adjustments for current dates
    sales = adjusted_sales(
        db=db,
        sales_date=args.sales_date,
        adjustments_date=args.adjustments_date,
        sales_through=args.roster_date,
        data_period=data_period,
    )
    sales_adjusted_hybrid_sep, sales_adjusted = sales
    # db.table("ValidSalesAdjustedHybridsSeparate").show()
    # db.table("ValidSalesAdjusted").show()

    # process roster for current dates and config
    h = args.config.hierarchy
    sfs = [x.value for x in args.config.sales_forces]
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
    db.table("ValidNewHire").show()
    db.table("ValidLoa").show()
    db.table("ValidTransfer").show()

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

def build_calc_parser(
    subparsers: argparse._SubParsersAction,
) -> argparse.ArgumentParser:
    calc_parser = subparsers.add_parser(
        name="calc",
        description="Run calculation locally",
        help="run specified calculations",
    )
    calc_parser.add_argument(
        "-s",
        "--sales-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for sales data, iso format YYYY-MM-DD",
    )
    calc_parser.add_argument(
        "-r",
        "--roster-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for roster, iso format YYYY-MM-DD",
    )
    calc_parser.add_argument(
        "-a",
        "--adjustments-date",
        required=True,
        type=lambda x: date.fromisoformat(x),
        help="Date to use for sales adjustments data, iso format YYYY-MM-DD",
    )

    return calc_parser
