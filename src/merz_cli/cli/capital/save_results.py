import argparse
import os
from datetime import date

import polars as pl
from xlsxwriter import Workbook


def get_payout_month_str(payout_month: date) -> str:
    return payout_month.strftime("%Y%m")


def get_results_excel_path(payout_month: date, write_local: bool) -> str:
    payout_month_str = get_payout_month_str(payout_month)
    payout_month_db_dir_name = payout_month.strftime("%Y-%m")

    excel_file_name = f"Capital_Payout_{payout_month_str}.xlsx"
    excel_file_path = os.path.expanduser(f"~/merz/db/capital/{payout_month_db_dir_name}/results/{excel_file_name}")

    if write_local:
        excel_file_path = excel_file_name 

    return excel_file_path


def save_to_database(
    results: dict[str, pl.DataFrame], args: argparse.Namespace
) -> None:
    if args.db_uri is None or args.db_uri == "":
        print(f"Database URI is not valid: {args.db_uri}")

    payout_month_str = get_payout_month_str(args.payout_month)

    for tn, df in results.items():
        table_name = f"CAPITAL_{tn}_{payout_month_str}"

        print(f"Writing table '{table_name}' to database")
        try:
            nr = df.write_database(
                table_name=table_name, connection=args.db_uri, if_table_exists="fail"
            )
        except Exception as e:
            overwrite = input(f"Table '{table_name}' already exists, overwrite it? (y/N): ")
            if overwrite != "y":
                print(f"Aborted write of table '{table_name}'")
                continue

            nr = df.write_database(
                table_name=table_name, connection=args.db_uri, if_table_exists="replace"
            )

        print(f"Wrote '{table_name}' to data base")
        print(f"\t{nr} rows written")

    print()


def save_to_excel(
    results: dict[str, pl.DataFrame], args: argparse.Namespace
) -> None:
    excel_file_path = get_results_excel_path(args.payout_month, args.write_excel_local)

    if os.path.exists(excel_file_path):
        print(f"\n\tFile Path: \"{excel_file_path}\"")
        confirm = input("\tThe file path exist do you want to overwrite? (y/N):")

        if confirm.lower() != "y":
            print("\n\tNot saving to excel.\n")
            return 

    excel_wb = Workbook(excel_file_path)
    print(f"\n\tWRITING EXCEL FILE: \"{excel_wb.filename}\"\n") 

    for sheet_name, df in results.items():
        revenue_col_formats = {
            c: "$#,##0.00"
            for c in df.columns
            if "revenue" in c.lower()
        }
        commission_col_formats = {
            c: "$#,##0.00"
            for c in df.columns
            if "commission" in c.lower()
        }
        id_col_formats = {
            c: "####"
            for c in df.columns
            if "bmid" in c.lower()
        }

        df.write_excel(
            workbook=excel_wb, 
            worksheet=sheet_name[:30],
            column_formats={
                **id_col_formats,
                **revenue_col_formats,
                **commission_col_formats,
            }
        )
        print(f"\tWrote sheet: {sheet_name:30} {df.shape}")

    excel_wb.close()
