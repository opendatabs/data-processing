"""ETL pipeline for AWA Schwarzarbeitsbekämpfung (BGSA-Kontrollen Basel-Stadt).

Reads the case-level export of the AWA Schwarzarbeitskontrollen (one row per
Fall) and publishes two datasets: the number of Betriebskontrollen and the
number of Personenkontrollen per Kontrollmonat.

Counting rules:
    * Every recorded Kontrolldatum (``KONTROLLE1``–``KONTROLLE50``) is one
      Betriebskontrolle in the month of that date. A case without any
      Kontrolldatum (mostly In-House-Kontrollen) counts as one
      Betriebskontrolle in the month of its Eröffnungsdatum.
    * Personenkontrollen are only recorded per case and are assigned to the
      month of the case's first Kontrolldatum (or Eröffnungsdatum).

Data protection:
    The source contains data about natural and legal persons in connection with
    administrative and criminal proceedings (besonders schützenswerte
    Personendaten under IDG BS, which also covers juristische Personen). Only
    aggregated control counts leave this job:

    * Only the columns needed for the counts are read; identifiers, free text,
      industry and attributes of natural persons never enter memory.
    * Counts are aggregated per month; no exact dates are published.
    * There is no breakdown that narrows down the controlled companies or
      persons; Personenkontrollen are only split by Erwerbsstatus.
    * No outcomes (Verdachtsmomente, Sanktionen) are published.
"""

import logging
import os
from datetime import date
from pathlib import Path

import common
import pandas as pd
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)

SOURCE_FILE = Path(os.getenv("AWA_SCHWARZARBEIT_SOURCE", "data_orig/AWA_AWA_SCHWARZARBEIT.csv"))
OUTPUT_DIR = Path("data")
FTP_FOLDER = "awa/schwarzarbeit/"

FIRST_YEAR = 2010
VALID_STATUS = ["COMPLETED", "IN_PROGRESS"]
KONTROLL_DATE_COLUMNS = [f"KONTROLLE{i}" for i in range(1, 51)]
DATE_FORMAT = "%d.%m.%Y"

USED_COLUMNS = [
    "PROCESS_STATUS",
    "PROCESS_OPEN_DATE",
    "PERSONENKONTROLLEN_SELBST",
    "PERSONENKONTROLLEN_UNSELBST",
    "PERSONENKONTROLLEN_GESAMT",
    *KONTROLL_DATE_COLUMNS,
]

ERWERBSSTATUS = {
    "pk_selbststaendig": "Selbständig",
    "pk_unselbststaendig": "Unselbständig",
    "pk_unbekannt": "Unbekannt",
}

TIME_COLUMNS = ["datum", "jahr", "monat"]


def load_cases(path: Path) -> pd.DataFrame:
    """Load the case export, drop cancelled cases and parse all dates.

    Cases still in progress are kept, since their controls have already taken
    place. The first month not fully covered by the export is stored in
    ``df.attrs["cutoff"]``.
    """
    df = pd.read_csv(path, sep=";", dtype=str, usecols=USED_COLUMNS, encoding="utf-8")
    logger.info("Read %d cases from %s.", len(df), path)

    df = df[df["PROCESS_STATUS"].isin(VALID_STATUS)].copy()
    df[KONTROLL_DATE_COLUMNS] = df[KONTROLL_DATE_COLUMNS].apply(pd.to_datetime, format=DATE_FORMAT, errors="coerce")
    df["eroeffnung"] = pd.to_datetime(df["PROCESS_OPEN_DATE"], format=DATE_FORMAT, errors="coerce")
    df["anzahl_kontrolldaten"] = df[KONTROLL_DATE_COLUMNS].notna().sum(axis=1)
    df["erste_kontrolle"] = df[KONTROLL_DATE_COLUMNS].min(axis=1).fillna(df["eroeffnung"])
    df = df.join(_split_personenkontrollen(df))
    df.attrs["cutoff"] = _first_incomplete_month(df["eroeffnung"])
    logger.info(
        "Kept %d cases (%d without Kontrolldatum); data complete until %s.",
        len(df),
        (df["anzahl_kontrolldaten"] == 0).sum(),
        (df.attrs["cutoff"] - pd.DateOffset(months=1)).strftime("%Y-%m"),
    )
    return df


def _first_incomplete_month(eroeffnung: pd.Series) -> pd.Timestamp:
    """Return the first month not fully covered by the export (month of the latest Eröffnungsdatum, at most today)."""
    latest = min(eroeffnung.max(), pd.Timestamp(date.today()))
    return latest.to_period("M").to_timestamp()


def _split_personenkontrollen(df: pd.DataFrame) -> pd.DataFrame:
    """Split Personenkontrollen per case into selbständig, unselbständig and unbekannt.

    The source often leaves one of the two parts empty when it is zero, so a
    missing part is derived from the total. If only the total is known, it is
    counted as unbekannt.
    """
    selbst = pd.to_numeric(df["PERSONENKONTROLLEN_SELBST"], errors="coerce")
    unselbst = pd.to_numeric(df["PERSONENKONTROLLEN_UNSELBST"], errors="coerce")
    gesamt = pd.to_numeric(df["PERSONENKONTROLLEN_GESAMT"], errors="coerce")

    selbst = selbst.fillna(gesamt - unselbst)
    unselbst = unselbst.fillna(gesamt - selbst)
    unbekannt = gesamt.where(selbst.isna() & unselbst.isna())
    return pd.DataFrame(
        {"pk_selbststaendig": selbst, "pk_unselbststaendig": unselbst, "pk_unbekannt": unbekannt},
        index=df.index,
    ).clip(lower=0)


def _in_published_range(dates: pd.Series, cutoff: pd.Timestamp) -> pd.Series:
    """Mask for dates from ``FIRST_YEAR`` up to (excluding) the first incomplete month."""
    return (dates.dt.year >= FIRST_YEAR) & (dates < cutoff)


def _add_time_columns(df: pd.DataFrame, date_column: str) -> pd.DataFrame:
    df = df.copy()
    df["datum"] = df[date_column].dt.strftime("%Y-%m")
    df["jahr"] = df[date_column].dt.year.astype(int)
    df["monat"] = df[date_column].dt.month.astype(int)
    return df


def _sum_or_na(series: pd.Series) -> float:
    return series.sum(min_count=1)


def betriebskontrollen_dates(df: pd.DataFrame) -> pd.Series:
    """Return one date per Betriebskontrolle.

    Each Kontrolldatum of a case is one Betriebskontrolle. Cases without any
    Kontrolldatum contribute one Betriebskontrolle on their Eröffnungsdatum.
    """
    kontrolldaten = df[KONTROLL_DATE_COLUMNS].stack()
    ohne_datum = df.loc[df["anzahl_kontrolldaten"] == 0, "eroeffnung"]
    return pd.concat([kontrolldaten, ohne_datum], ignore_index=True).dropna()


def build_betriebskontrollen(df: pd.DataFrame) -> pd.DataFrame:
    """Anzahl Betriebskontrollen pro Monat."""
    dates = betriebskontrollen_dates(df)
    controls = pd.DataFrame({"kontrolldatum": dates[_in_published_range(dates, df.attrs["cutoff"])]})
    out = _add_time_columns(controls, "kontrolldatum").groupby(TIME_COLUMNS).size().rename("betriebskontrollen")
    return out.reset_index().sort_values(TIME_COLUMNS).reset_index(drop=True)


def build_personenkontrollen(df: pd.DataFrame) -> pd.DataFrame:
    """Anzahl Personenkontrollen pro Monat und Erwerbsstatus."""
    cases = _add_time_columns(df[_in_published_range(df["erste_kontrolle"], df.attrs["cutoff"])], "erste_kontrolle")
    wide = cases.groupby(TIME_COLUMNS)[list(ERWERBSSTATUS)].agg(_sum_or_na)
    out = (
        wide.rename(columns=ERWERBSSTATUS)
        .rename_axis(columns="erwerbsstatus")
        .stack()
        .rename("personenkontrollen")
        .dropna()
        .astype(int)
        .reset_index()
    )
    return out.sort_values([*TIME_COLUMNS, "erwerbsstatus"]).reset_index(drop=True)


DATASETS = [
    {
        "dataset_id": "100551",
        "filename": "100551_schwarzarbeit_betriebskontrollen.csv",
        "builder": build_betriebskontrollen,
    },
    {
        "dataset_id": "100552",
        "filename": "100552_schwarzarbeit_personenkontrollen.csv",
        "builder": build_personenkontrollen,
    },
]


def main() -> None:
    """Build the Schwarzarbeit control datasets, write them to ``data/`` and upload them to FTP and Huwise."""
    cases = load_cases(SOURCE_FILE)
    OUTPUT_DIR.mkdir(exist_ok=True)
    for dataset in DATASETS:
        out = dataset["builder"](cases)
        path = OUTPUT_DIR / dataset["filename"]
        out.to_csv(path, index=False)
        logger.info("Wrote %d rows to %s.", len(out), path)
        common.update_ftp_and_odsp(str(path), FTP_FOLDER, dataset["dataset_id"])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logger.info("Executing %s...", __file__)
    main()
    logger.info("Job successful.")
