import logging
import os
import sqlite3

import common
import common.change_tracking as ct
import pandas as pd


def main():
    datasets = [
        {
            "data_file": "data/jugend/2009/Daten_Befragung_jugend_2009.csv",
            "var_file": "data/jugend/2009/Variablen_Befragung_jugend_2009.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_jugend_2009.db",
            "ftp_folder": "jugend",
        },
        {
            "data_file": "data/jugend/2013/Daten_Befragung_jugend_2013.csv",
            "var_file": "data/jugend/2013/Variablen_Befragung_jugend_2013.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_jugend_2013.db",
            "ftp_folder": "jugend",
        },
        {
            "data_file": "data/jugend/2017/Daten_Befragung_jugend_2017.csv",
            "var_file": "data/jugend/2017/Variablen_Befragung_jugend_2017.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_jugend_2017.db",
            "ftp_folder": "jugend",
        },
        {
            "data_file": "data/jugend/2021/Daten_Befragung_jugend_2021.csv",
            "var_file": "data/jugend/2021/Variablen_Befragung_jugend_2021.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_jugend_2021.db",
            "ftp_folder": "jugend",
        },
        {
            "data_file": "data/jugend/2025/Daten_Befragung_jugend_2025.csv",
            "var_file": "data/jugend/2025/Variablen_Befragung_jugend_2025.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_jugend_2025.db",
            "ftp_folder": "jugend",
        },
        {
            "data_file": "data/jugend/alle_jahre/Daten_Befragung_jugend_alle_jahre.csv",
            "var_file": "data/jugend/alle_jahre/Variablen_Befragung_jugend_alle_jahre.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_jugend_alle_jahre.db",
            "ftp_folder": "jugend",
        },
        {
            "data_file": "data/55plus/2023/Daten_Befragung_55_plus_2023.csv",
            "var_file": "data/55plus/2023/Variablen_Befragung_55_plus_2023.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_55plus_2023.db",
            "ftp_folder": "55plus",
        },
        {
            "data_file": "data/55plus/2019/Daten_Befragung_55_plus_2019.csv",
            "var_file": "data/55plus/2019/Variablen_Befragung_55_plus_2019.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_55plus_2019.db",
            "ftp_folder": "55plus",
        },
        {
            "data_file": "data/55plus/2015/Daten_Befragung_55_plus_2015.csv",
            "var_file": "data/55plus/2015/Variablen_Befragung_55_plus_2015.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_55plus_2015.db",
            "ftp_folder": "55plus",
        },
        {
            "data_file": "data/55plus/2011/Daten_Befragung_55_plus_2011.csv",
            "var_file": "data/55plus/2011/Variablen_Befragung_55_plus_2011.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_55plus_2011.db",
            "ftp_folder": "55plus",
        },
        {
            "data_file": "data/Bevoelkerung/2011/Daten_Befragung_Bevoelkerung_2011.csv",
            "var_file": "data/Bevoelkerung/2011/Variablen_Befragung_Bevoelkerung_2011.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_Bevoelkerung_2011.db",
            "ftp_folder": "bevoelkerung",
        },
        {
            "data_file": "data/Bevoelkerung/2015/Daten_Befragung_Bevoelkerung_2015.csv",
            "var_file": "data/Bevoelkerung/2015/Variablen_Befragung_Bevoelkerung_2015.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_Bevoelkerung_2015.db",
            "ftp_folder": "bevoelkerung",
        },
        {
            "data_file": "data/Bevoelkerung/2019/Daten_Befragung_Bevoelkerung_2019.csv",
            "var_file": "data/Bevoelkerung/2019/Variablen_Befragung_Bevoelkerung_2019.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_Bevoelkerung_2019.db",
            "ftp_folder": "bevoelkerung",
        },
        {
            "data_file": "data/Bevoelkerung/2023/Daten_Befragung_Bevoelkerung_2023.csv",
            "var_file": "data/Bevoelkerung/2023/Variablen_Befragung_Bevoelkerung_2023.csv",
            "export_folder": "datasette",
            "export_file": "Befragung_Bevoelkerung_2023.db",
            "ftp_folder": "bevoelkerung",
        },
    ]

    for ds in datasets:
        convert_to_sqlite(
            data_file=ds["data_file"],
            var_file=ds["var_file"],
            export_folder=ds["export_folder"],
            export_file=ds["export_file"],
            ftp_folder=ds["ftp_folder"],
        )


def convert_to_sqlite(data_file, var_file, export_folder, export_file, ftp_folder):
    if ct.has_changed(data_file):
        # Load the data
        data = pd.read_csv(data_file)

        # Create a connection
        export_path = os.path.join("data", export_folder, export_file)
        conn = sqlite3.connect(export_path)

        # Write the data to the database
        data.to_sql("Antworten", con=conn, if_exists="replace", index=False)

        # TODO: Use var_file to create descriptions of columns

        # Create indices for every column except weight and year
        columns_to_index = [col for col in data.columns if col not in ["weight", "Jahr", "ID"]]
        common.create_indices(conn, "Antworten", columns_to_index)

        # Upload to ftp
        common.upload_ftp(
            export_path,
            remote_path=f"befragungen/{ftp_folder}",
        )

        conn.close()
        ct.update_hash_file(data_file)


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    logging.info(f"Executing {__file__}...")
    main()
    logging.info("Job successfully completed!")
