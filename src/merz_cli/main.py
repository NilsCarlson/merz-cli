from merz_cli.cli import run_cli
from merz_cli.context import AppContext


def main():
    with AppContext() as ctx:
        run_cli(ctx)


# ITM PDM
# TODO: update HistoricalProductSales columns, include 'Brand To Use'
# TODO: ask for confirmation
# TODO: calc command handle missing files in cache
# TODO: cache command default check if today is in cache, latest cached dates
# TODO: cache sales, roster, adjustments dates
# TODO: refresh db data with sftp?
# TODO: build flowfile pipeline
# TODO: run pipeline (with specified dates)
# TODO: write results to database
# TODO: write results to local files
# TODO: list reports
# TODO: publish reports
# TODO: monthly attainment summary
# TODO: momentum usage
#
# CAPITAL
# TODO: ad/nd semester end payout
# TODO: add to the config file, rd_multi, css_multi
# TODO: cache blob files


if __name__ == "__main__":
    main()
