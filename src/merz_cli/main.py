import os

import pyodbc

from merz_cli.cli import run_cli
from merz_cli.config import load_config
from merz_cli.sftp import SftpClient


def main():
    # load config ~/.config/itm-pdm-pay/config.toml
    config = load_config()

    # create sftp client
    sftp_client = SftpClient(
        host=config.sftp.host,
        port=config.sftp.port,
        username=os.getenv("MERZ_SFTP_USER", ""),
        password=os.getenv("MERZ_SFTP_PASSWORD", ""),
    )
    sftp_client.connect()

    # create pyodbc database connection
    db_connection = pyodbc.connect(os.getenv("MERZ18_CONNSTR", ""))
    db = {
        "read_uri": os.getenv("MERZ18_READ_URI", ""),
        "write_uri": os.getenv("MERZ18_URI", ""),
        "conn": db_connection,
    }
    
    # run cli
    run_cli(config, sftp_client, db)

    # close the sftp client
    sftp_client.close()
    # close pyodbc connection
    db_connection.close()

    print("""
# ITM PDM 
TODO: update HistoricalProductSales columns, include 'Brand To Use'
TODO: ask for confirmation
TODO: calc command handle missing files in cache
TODO: cache command default check if today is in cache, latest cached dates
TODO: cache sales, roster, adjustments dates
TODO: refresh db data with sftp?
TODO: build flowfile pipeline
TODO: run pipeline (with specified dates)
TODO: write results to database
TODO: write results to local files
TODO: list reports
TODO: publish reports
TODO: monthly attainment summary
TODO: momentum usage

# CAPITAL
TODO: ad/nd semester end payout
TODO: add to the config file, rd_multi, css_multi
TODO: cache blob files
""")


if __name__ == "__main__":
    main()
