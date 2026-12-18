import logging
from pathlib import Path

import common
import common.change_tracking as ct
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

DATA_ORIG = Path("data_orig")
DATA = Path("data")
SHEET_LOHNTABELLE = "Lohntabelle für BAPS und Extern"
SHEET_INFO = "Informationen"
LABEL_GUELTIGKEIT = "Gültigkeit der Lohntabelle"
TARGET_CSV = "100123_Lohntabelle_Basel_Stadt.csv"
TARGET_EMBARGO = "100123_Lohntabelle_Basel_Stadt_embargo.txt"
COLUMNS = [
    "Jahr",
    "Gueltigkeit",
    "Lohnklassen",
    "Lohnstufe",
    "JahrBruttoLohnOhne13",
    "MonatBruttoOhne13",
    "StundenBruttoOhne13",
    "JahrBruttoLohnMit13",
    "Sortiervariable",
]
# Locale-independent month abbreviations, as used in the existing CSV (e.g. "01Jan2026")
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def get_gueltigkeit(excel_path: Path) -> pd.Timestamp:
    """Read the validity date from the 'Informationen' sheet."""
    df = pd.read_excel(excel_path, sheet_name=SHEET_INFO, header=None)
    for _, row in df.iterrows():
        values = row.tolist()
        for i, value in enumerate(values[:-1]):
            if isinstance(value, str) and value.strip() == LABEL_GUELTIGKEIT:
                return pd.Timestamp(values[i + 1])
    raise ValueError(f"'{LABEL_GUELTIGKEIT}' not found in sheet '{SHEET_INFO}' of {excel_path.name}")


def transform(excel_path: Path) -> pd.DataFrame:
    """Transform the Excel into the format of 100123_Lohntabelle_Basel_Stadt.csv."""
    gueltig_ab = get_gueltigkeit(excel_path)
    df = pd.read_excel(excel_path, sheet_name=SHEET_LOHNTABELLE, header=None)
    # Columns: Lohnklasse, Stufe, Gruppe, Brutto Jahr o.13.ML, Brutto Monat o.13.ML, Std 1/2184 o.13.ML, Brutto Jahr inkl.13.ML
    df = df.iloc[:, :7]
    df.columns = ["Lohnklasse", "Stufe", "Gruppe", "JahrOhne13", "MonatOhne13", "StundeOhne13", "JahrMit13"]
    # Keep only data rows (header rows have no numeric Lohnklasse)
    df["Lohnklasse"] = pd.to_numeric(df["Lohnklasse"], errors="coerce")
    df = df[df["Lohnklasse"].notna() & df["Stufe"].notna()].copy()

    stufe = df["Stufe"].astype(str).str.strip()
    stufe = stufe.where(~stufe.str.isdigit(), stufe.str.zfill(2))

    df_out = pd.DataFrame(
        {
            "Jahr": gueltig_ab.year,
            "Gueltigkeit": f"{gueltig_ab.day:02d}{MONTHS[gueltig_ab.month - 1]}{gueltig_ab.year}",
            "Lohnklassen": df["Lohnklasse"].astype(int),
            "Lohnstufe": stufe,
            "JahrBruttoLohnOhne13": pd.to_numeric(df["JahrOhne13"]).round(2),
            "MonatBruttoOhne13": pd.to_numeric(df["MonatOhne13"]).round(2),
            "StundenBruttoOhne13": pd.to_numeric(df["StundeOhne13"]).round(2),
            "JahrBruttoLohnMit13": pd.to_numeric(df["JahrMit13"]).round(2),
        }
    )
    df_out["Sortiervariable"] = df_out.groupby("Lohnklassen").cumcount() + 1
    df_out = df_out[COLUMNS].reset_index(drop=True)

    if df_out.empty:
        raise ValueError(f"No data rows found in sheet '{SHEET_LOHNTABELLE}' of {excel_path.name}")
    if df_out[COLUMNS[4:8]].isna().any().any():
        raise ValueError(f"Missing salary values in {excel_path.name}")
    return df_out


def format_number(value: float) -> str:
    """Write numbers like the existing CSV: 44757, 3729.75, 20.49 (no trailing .0)."""
    return f"{value:.2f}".rstrip("0").rstrip(".")


def write_csv(df: pd.DataFrame, csv_path: Path) -> None:
    df = df.copy()
    for col in ["JahrBruttoLohnOhne13", "MonatBruttoOhne13", "StundenBruttoOhne13", "JahrBruttoLohnMit13"]:
        df[col] = df[col].map(format_number)
    df.to_csv(csv_path, index=False)


def send_notification(excel_path: Path, csv_path: Path, df: pd.DataFrame) -> None:
    gueltigkeit = df["Gueltigkeit"].iloc[0]
    text = (
        "Hallo zusammen\n\n"
        f"In OGD-DataExch/HR/Lohntabelle/ wurde ein neues Excel mit Lohntabellen-Daten hinterlegt: {excel_path.name}\n"
        f"Daraus wurde in OGD-DataExch/HR/Personalbestand/ das CSV {csv_path.name} erstellt "
        f"({len(df)} Zeilen, Gültigkeit {gueltigkeit}, Lohnklassen {df['Lohnklassen'].min()}-{df['Lohnklassen'].max()}).\n\n"
        "Bitte jetzt manuell:\n"
        f"1. Die Zeilen aus {csv_path.name} an {TARGET_CSV} (ebenfalls in OGD-DataExch/HR/Personalbestand/) anhängen.\n"
        f"2. Falls die Daten erst später publiziert werden dürfen: das Embargo in {TARGET_EMBARGO} setzen "
        "(Format YYYY-MM-DDThh:mm, z.B. 2027-01-05T08:30). Das Embargo-File immer vor dem Anhängen der Daten anpassen!\n"
        f"3. Danach kann {csv_path.name} gelöscht werden.\n\n"
        "Kind regards,\nYour automated Open Data Basel-Stadt Python Job"
    )
    msg = common.email_message(subject=f"Lohntabelle: Neues Excel {excel_path.name} hinterlegt", text=text)
    common.send_email(msg)
    logging.info("Notification e-mail sent:\n%s", text)


def main():
    excel_files = sorted(p for p in DATA_ORIG.glob("*.xlsx") if not p.name.startswith("~$"))
    if not excel_files:
        logging.info("No Excel files found in %s.", DATA_ORIG)
        return

    for excel_path in excel_files:
        if not ct.has_changed(str(excel_path)):
            logging.info("No changes in %s.", excel_path.name)
            continue

        logging.info("New or changed Excel found: %s", excel_path.name)
        df = transform(excel_path)
        csv_path = DATA / f"{excel_path.stem}.csv"
        write_csv(df, csv_path)
        logging.info("Saved %s (%d rows).", csv_path, len(df))

        send_notification(excel_path, csv_path, df)
        ct.update_hash_file(str(excel_path))


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    logging.info(f"Executing {__file__}...")
    main()
    logging.info("Job successful.")
