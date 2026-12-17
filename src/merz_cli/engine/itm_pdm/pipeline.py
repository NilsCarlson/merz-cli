import argparse

import duckdb

from .catchup import calculate_catchup
from .consistency import calculate_consistency
from .curve_payout import calculate_curve_payout
from .draw_payout import calculate_draw_payout
from .eligibility import calculate_eligibility
from .eligibility_payout import (
    calculate_eligibility_curve_payout,
    calculate_eligibility_draw_payout,
)
from .goals import adjusted_goals
from .inline_promotion import calculate_inline_promotion
from .payout_format import format_payouts
from .presidents_club import calculate_presidents_club
from .rookie_of_the_year import calculate_rookie_of_the_year
from .roster import processed_roster
from .sales import adjusted_sales
from .state import PipelineState


def execute_pipeline(
    db: duckdb.DuckDBPyConnection,
    args: argparse.Namespace,
) -> PipelineState:
    sales_through = getattr(args, "sales_through", None) or args.roster_date
    state = PipelineState(
        db=db,
        config=args.ctx.config,
        sales_date=args.sales_date,
        roster_date=args.roster_date,
        adjustments_date=args.adjustments_date,
        sales_through=sales_through,
    )

    # Phase 1: Preprocessing & Eligibility
    adjusted_goals(state)
    adjusted_sales(state)
    processed_roster(state)
    calculate_eligibility(state)

    # Phase 2: Core Payouts, Eligibility Payouts & Catch-Up
    calculate_draw_payout(state)
    calculate_curve_payout(state)
    calculate_eligibility_draw_payout(state)
    calculate_eligibility_curve_payout(state)
    calculate_catchup(state)

    # Phase 3: Consistency, President's Club, Rookie of the Year & Inline Promotion
    calculate_consistency(state)
    calculate_presidents_club(state)
    calculate_rookie_of_the_year(state)
    calculate_inline_promotion(state)

    # Phase 4: Final Formatted Outputs
    format_payouts(state)

    return state
