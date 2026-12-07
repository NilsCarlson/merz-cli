import argparse

import duckdb

from .catchup import calculate_catchup
from .curve_payout import calculate_curve_payout
from .draw_payout import calculate_draw_payout
from .eligibility import calculate_eligibility
from .eligibility_payout import (
    calculate_eligibility_curve_payout,
    calculate_eligibility_draw_payout,
)
from .goals import adjusted_goals
from .roster import processed_roster
from .sales import adjusted_sales
from .state import PipelineState


def execute_pipeline(
    db: duckdb.DuckDBPyConnection,
    args: argparse.Namespace,
    data_period: str | None = None,
) -> PipelineState:
    state = PipelineState(
        db=db,
        config=args.ctx.config,
        sales_date=args.sales_date,
        roster_date=args.roster_date,
        adjustments_date=args.adjustments_date,
        sales_through=args.roster_date,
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

    # Phase 3 TODO:
    # - calculate_consistency(state)
    # - calculate_presidents_club(state)
    # - calculate_inline_promotion(state)
    #
    # Phase 4 TODO:
    # - format_payouts(state)

    return state
