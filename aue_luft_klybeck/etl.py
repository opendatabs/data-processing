import io
import logging
import os
import shutil
from pathlib import Path
from typing import Any

import common
import markdown
import msal
import pandas as pd
import requests
from decentlab import query
from dotenv import load_dotenv
from markdown_newtab import NewTabExtension

load_dotenv()

# Set LOCAL_RUN=true in .env to skip the SharePoint download (offline dev on Mac).
LOCAL_RUN = os.getenv("LOCAL_RUN", "false").lower() in ("1", "true", "yes", "y")

TENANT_ID = os.getenv("SHAREPOINT_TENANT_ID")
CLIENT_ID = os.getenv("SHAREPOINT_CLIENT_ID")
SHAREPOINT_HOST = os.getenv("SHAREPOINT_HOST")
SITE_NAME = os.getenv("SHAREPOINT_SITE_NAME_AUE_LUFT_KLYBECK")
CERT_PATH = os.getenv("SHAREPOINT_CERT_PATH")
THUMBPRINT = os.getenv("SHAREPOINT_THUMBPRINT")

SHAREPOINT_ROOT = "Klybeck"
SHAREPOINT_BASE = f"{SHAREPOINT_ROOT}/Immissionsüberwachung/Dashboard_Klybeck"
DATA_ORIG_PATH = Path("data_orig")

SOURCE_LOCAL_NAME = "Tabelle_KlybeckDaten_Dashboard.xlsx"
PLANNED_LOCAL_NAME = "Geplante_Messungen.xlsx"
COORDINATES_LOCAL_NAME = "Koordinaten_Messstandorte_Klybeck.xlsx"
EXCEEDANCE_LOCAL_NAME = "Gemessene_Ueberschreitungen.xlsx"
TEXTS_LOCAL_NAME = "Texte.xlsx"

# Map of SharePoint file paths to the local file names we store them under.
SHAREPOINT_FILES = {
    f"{SHAREPOINT_BASE}/Entwicklung Tabelle/ENTWURF_Auswertungstabelle_Klybeck_NEU.xlsx": SOURCE_LOCAL_NAME,
    f"{SHAREPOINT_BASE}/Planung Messungen/Geplante_Messungen.xlsx": PLANNED_LOCAL_NAME,
    f"{SHAREPOINT_BASE}/Planung Messungen/Koordinaten_Messstandorte_Klybeck.xlsx": COORDINATES_LOCAL_NAME,
    f"{SHAREPOINT_BASE}/Ueberschreitungen/{EXCEEDANCE_LOCAL_NAME}": EXCEEDANCE_LOCAL_NAME,
    f"{SHAREPOINT_BASE}/{TEXTS_LOCAL_NAME}": TEXTS_LOCAL_NAME,
}
SOURCE_FILE = DATA_ORIG_PATH / SOURCE_LOCAL_NAME
SOURCE_SHEET = "DUMMIE-D2_Abfrage-Dashboard (2)"
PLANNED_SOURCE_FILE = DATA_ORIG_PATH / PLANNED_LOCAL_NAME
COORDINATES_SOURCE_FILE = DATA_ORIG_PATH / COORDINATES_LOCAL_NAME
EXCEEDANCE_SOURCE_FILE = DATA_ORIG_PATH / EXCEEDANCE_LOCAL_NAME
TEXTS_SOURCE_FILE = DATA_ORIG_PATH / TEXTS_LOCAL_NAME
TEXTS_SOURCE_SHEET = "Texte"
OUTPUT_DIR = Path("data")

FEINSTAUB_OUTPUT_FILE = OUTPUT_DIR / "100523_feinstaub_hochgeladen.csv"
FEINSTAUB_INCREMENT_DIR = OUTPUT_DIR / "100523_feinstaub"
FEINSTAUB_FTP_FOLDER = "aue/luft/100523_feinstaub"
FEINSTAUB_LOOKBACK = "3d"
FEINSTAUB_METADATA_FILE = OUTPUT_DIR / "metadata_feinstaub.csv"
DUST_OUTPUT_FILE = OUTPUT_DIR / "100524_staubgebundene_schadstoffe_klybeck.csv"
VOLATILE_OUTPUT_FILE = OUTPUT_DIR / "100525_fluechtige_schadstoffe_klybeck.csv"
EXCEEDANCE_OUTPUT_FILE = OUTPUT_DIR / "100526_gemessene_ueberschreitungen_klybeck.xlsx"
PLANNED_OUTPUT_FILE = OUTPUT_DIR / "100527_geplante_messungen.xlsx"
COORDINATES_OUTPUT_FILE = OUTPUT_DIR / "100528_koordinaten_klybeck.xlsx"
TEXTS_OUTPUT_FILE = OUTPUT_DIR / "100531_texte_klybeck.csv"

DECENTLAB_DOMAIN = "bl-lufthygieneamt.decentlab.com"
DECENTLAB_API_KEY = os.getenv("API_KEY_DECENTLAB")
FEINSTAUB_STANDORTE = {
    "16300": "KLYBECK 1",
    "16301": "KLYBECK 2",
    "16302": "KLYBECK 3",
    "16303": "KLYBECK 4",
    "16304": "KLYBECK 5",
    "16305": "KLYBECK 6",
}
FEINSTAUB_PM_COLUMN = "sensirion-sps30-pm2_5"
FEINSTAUB_COLUMNS = ["timestamp", "standort", FEINSTAUB_PM_COLUMN]

# AirDB (Messnetz BS) – Meteostation Areal Klybeck (bsKYM), 10-minute values.
METEO_OUTPUT_FILE = OUTPUT_DIR / "100532_meteo_klybeck.csv"
AIRDB_BASE_URL = "https://airdbswiss.ch/tor/api"
AIRDB_API_KEY = os.getenv("AIRDB_API_KEY")
AIRDB_CHANNEL_PREFIX = "BS:bsKYM:MO"
AIRDB_START = "2026-09-24T00:00:00Z"  # first data of the station
# AirDB sensor -> output column. Units according to AirDB metadata.
METEO_SENSORS = {
    "T_amb": "lufttemperatur",  # °C
    "H_rel": "relative_luftfeuchte",  # %
    "P_amb": "luftdruck",  # hPa
    "PRECIP": "niederschlag",  # mm
    "HAIL": "hagel",  # Treffer/cm²
    "WS_vect": "windgeschwindigkeit",  # m/s
    "WS_max": "windgeschwindigkeit_max",  # m/s
    "WD_vect": "windrichtung",  # °
}

PASSIVE_PARAMS = {"Benzol", "∑CKW", "Naphthalin", "Naphtalin", "Quecksilber"}
ACTIVE_PARAMS = {"∑Aniline", "Nitrobenzol", "Phenol", "Methylphenole"}
DUST_PARAMS = {"PM10", "∑PAK", "Benzo(a)pyren"}

TARGET_COLUMNS = [
    "messbeginn",
    "messende",
    "standort",
    "parameter",
    "messwert",
    "interventionswert",
    "warnwert",
    "einheit",
    "messmethode",
]


def _normalize_parameter(value: Any) -> str:
    parameter = str(value).strip()
    if parameter == "PM 10":
        return "PM10"
    if parameter == "Naphtalin":
        return "Naphthalin"
    return parameter


def _format_date(value: Any) -> str:
    """Normalize dates to ``YYYY-MM-DD``.

    SharePoint cells may be real Excel datetimes, ISO ``YYYY-MM-DD`` strings, or
    German ``DD.MM.YYYY`` strings. ISO strings must be parsed as year-month-day:
    ``dayfirst=True`` on ``2026-07-04`` would silently turn 4 July into 7 April.
    """
    if value is None or value == "":
        return ""
    try:
        if pd.isna(value):
            return ""
    except (TypeError, ValueError):
        pass

    if hasattr(value, "strftime") and not isinstance(value, str):
        try:
            return value.strftime("%Y-%m-%d")
        except (TypeError, ValueError, OverflowError):
            pass

    text = str(value).strip()
    if not text or text.lower() == "nan":
        return ""

    ts = pd.to_datetime(text, errors="coerce", format="%Y-%m-%d")
    if pd.isna(ts):
        ts = pd.to_datetime(text, errors="coerce", format="%d.%m.%Y")
    if pd.isna(ts):
        ts = pd.to_datetime(text, errors="coerce", dayfirst=True)
    if pd.isna(ts):
        return text
    return ts.strftime("%Y-%m-%d")


def _format_number(value: Any, decimals: int | None = None) -> str:
    if pd.isna(value) or value == "":
        return ""
    number = float(value)
    if decimals is None:
        return f"{number:g}"
    return f"{number:.{decimals}f}"


def _messmethode(parameter: str) -> str:
    if parameter in PASSIVE_PARAMS:
        return "VOC-Passivsammler"
    if parameter in ACTIVE_PARAMS:
        return "Aktivsammler"
    if parameter in DUST_PARAMS:
        return "Gravimetrie"
    return ""


def _publish_exceedances() -> None:
    """Copy the exceedance workbook from data_orig and publish it.

    The file is downloaded from SharePoint into ``data_orig``. Here we copy it
    to the output folder under its OGD name and upload/publish it via FTP and ODS.
    """
    if not EXCEEDANCE_SOURCE_FILE.exists():
        raise FileNotFoundError(f"Exceedance file not found: {EXCEEDANCE_SOURCE_FILE}")

    shutil.copyfile(EXCEEDANCE_SOURCE_FILE, EXCEEDANCE_OUTPUT_FILE)
    logging.info("Copied %s to %s", EXCEEDANCE_SOURCE_FILE, EXCEEDANCE_OUTPUT_FILE)
    common.update_ftp_and_odsp(str(EXCEEDANCE_OUTPUT_FILE), "aue/luft/", "100526")


def get_graph_token() -> str:
    with open(CERT_PATH, "r") as f:
        private_key = f.read()

    app = msal.ConfidentialClientApplication(
        client_id=CLIENT_ID,
        authority=f"https://login.microsoftonline.com/{TENANT_ID}",
        client_credential={
            "thumbprint": THUMBPRINT,
            "private_key": private_key,
        },
    )

    result = app.acquire_token_for_client(scopes=["https://graph.microsoft.com/.default"])

    if "access_token" not in result:
        raise RuntimeError(f"Auth failed: {result.get('error_description')}")

    return result["access_token"]


def get_site_id(token: str) -> str:
    url = f"https://graph.microsoft.com/v1.0/sites/{SHAREPOINT_HOST}:/sites/{SITE_NAME}"

    r = requests.get(
        url,
        headers={"Authorization": f"Bearer {token}"},
    )
    r.raise_for_status()

    return r.json()["id"]


def get_drive_id(token: str, site_id: str) -> str:
    url = f"https://graph.microsoft.com/v1.0/sites/{site_id}/drives?$select=name,id"

    r = requests.get(
        url,
        headers={"Authorization": f"Bearer {token}"},
    )
    r.raise_for_status()

    drives = r.json()["value"]

    drive = next(
        (d for d in drives if d["name"] == "Documents"),
        drives[0],
    )

    return drive["id"]


def download_file(
    token: str,
    drive_id: str,
    sharepoint_path: str,
    dest_path: Path,
) -> None:
    """Download a single file from SharePoint to ``dest_path``."""
    headers = {"Authorization": f"Bearer {token}"}

    dest_path.parent.mkdir(parents=True, exist_ok=True)

    url = f"https://graph.microsoft.com/v1.0/drives/{drive_id}/root:/{sharepoint_path}"

    r = requests.get(url, headers=headers)
    r.raise_for_status()

    download_url = r.json()["@microsoft.graph.downloadUrl"]

    logging.info("Downloading %s", sharepoint_path)

    file_r = requests.get(download_url, stream=True)
    file_r.raise_for_status()

    with open(dest_path, "wb") as f:
        for chunk in file_r.iter_content(chunk_size=8192):
            f.write(chunk)


def download_sharepoint_files(token: str, site_id: str) -> None:
    drive_id = get_drive_id(token, site_id)

    DATA_ORIG_PATH.mkdir(parents=True, exist_ok=True)

    for sharepoint_path, local_name in SHAREPOINT_FILES.items():
        download_file(
            token=token,
            drive_id=drive_id,
            sharepoint_path=sharepoint_path,
            dest_path=DATA_ORIG_PATH / local_name,
        )


def _to_long_schema(df: pd.DataFrame) -> pd.DataFrame:
    records: list[dict[str, str]] = []

    # First 4 rows contain metadata, following rows are measurement periods.
    for col_idx, col_name in enumerate(df.columns):
        if col_idx < 3:
            continue

        parameter = _normalize_parameter(df.iloc[0, col_idx])
        standort = str(col_name).split(".")[0].strip()
        interventionswert = _format_number(df.iloc[1, col_idx])
        warnwert = _format_number(df.iloc[2, col_idx])
        einheit = "" if pd.isna(df.iloc[3, col_idx]) else str(df.iloc[3, col_idx]).strip()
        messmethode = _messmethode(parameter)

        for row_idx in range(4, len(df)):
            messbeginn = _format_date(df.iloc[row_idx, 1])
            messende = _format_date(df.iloc[row_idx, 2])
            messwert = _format_number(df.iloc[row_idx, col_idx])

            record = {column: "" for column in TARGET_COLUMNS}
            record.update(
                {
                    "messbeginn": messbeginn,
                    "messende": messende,
                    "standort": standort,
                    "parameter": parameter,
                    "messwert": messwert,
                    "interventionswert": interventionswert,
                    "warnwert": warnwert,
                    "einheit": einheit,
                    "messmethode": messmethode,
                }
            )
            records.append(record)

    normalized = pd.DataFrame(records, columns=TARGET_COLUMNS)
    return normalized[
        ~(normalized["messbeginn"].eq("") & normalized["messende"].eq("") & normalized["messwert"].eq(""))
    ].reset_index(drop=True)


def fetch_source_file() -> None:
    """Download the source files from SharePoint into ``DATA_ORIG_PATH``."""
    token = get_graph_token()
    site_id = get_site_id(token)
    download_sharepoint_files(token, site_id)


def _publish_planned_measurements() -> None:
    """Copy the planned measurements workbook from data_orig and publish it.

    The file is downloaded from SharePoint into ``data_orig``. Here we copy it
    to the output folder under its OGD name and upload/publish it via FTP and ODS.
    """
    if not PLANNED_SOURCE_FILE.exists():
        raise FileNotFoundError(f"Planned measurements file not found: {PLANNED_SOURCE_FILE}")

    shutil.copyfile(PLANNED_SOURCE_FILE, PLANNED_OUTPUT_FILE)
    logging.info("Copied %s to %s", PLANNED_SOURCE_FILE, PLANNED_OUTPUT_FILE)
    common.update_ftp_and_odsp(str(PLANNED_OUTPUT_FILE), "aue/luft/", "100527")


def _publish_coordinates() -> None:
    """Copy the measurement location coordinates workbook and publish it.

    The file is downloaded from SharePoint into ``data_orig``. Here we copy it
    to the output folder under its OGD name, upload it via FTP and trigger an ODS reload.
    """
    if not COORDINATES_SOURCE_FILE.exists():
        raise FileNotFoundError(f"Coordinates file not found: {COORDINATES_SOURCE_FILE}")

    shutil.copyfile(COORDINATES_SOURCE_FILE, COORDINATES_OUTPUT_FILE)
    logging.info("Copied %s to %s", COORDINATES_SOURCE_FILE, COORDINATES_OUTPUT_FILE)
    common.update_ftp_and_odsp(str(COORDINATES_OUTPUT_FILE), "aue/luft/", "100528")


def _markdown_to_html(value: Any) -> Any:
    if pd.isna(value) or value == "":
        return value
    html = markdown.markdown(str(value), extensions=["nl2br", NewTabExtension()]).strip()
    # These texts are injected into existing elements, so drop wrapping <p> tags.
    html = html.replace("</p>\n<p>", "<br><br>").replace("</p><p>", "<br><br>")
    if html.startswith("<p>") and html.endswith("</p>"):
        html = html[3:-4]
    return html


def _publish_texts() -> None:
    """Convert editorial Markdown texts to HTML and publish the dataset."""
    if not TEXTS_SOURCE_FILE.exists():
        raise FileNotFoundError(f"Texts file not found: {TEXTS_SOURCE_FILE}")

    texts_df = pd.read_excel(TEXTS_SOURCE_FILE, sheet_name=TEXTS_SOURCE_SHEET)
    expected_columns = {"id", "bereich", "hinweis", "text"}
    missing_columns = expected_columns - set(texts_df.columns)
    if missing_columns:
        raise ValueError(f"Texts sheet is missing columns: {sorted(missing_columns)}")

    logging.info("Converting %s editorial texts from Markdown to HTML...", len(texts_df))
    texts_df["text_html"] = texts_df["text"].apply(_markdown_to_html)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    texts_df.to_csv(TEXTS_OUTPUT_FILE, sep=";", index=False, encoding="utf-8")
    logging.info("Wrote %s rows to %s", len(texts_df), TEXTS_OUTPUT_FILE)
    common.update_ftp_and_odsp(str(TEXTS_OUTPUT_FILE), "aue/luft/", "100531")


def _normalize_feinstaub_column_name(column_name: str, device: str) -> str:
    prefix = f"{device}."
    if column_name.startswith(prefix):
        return column_name[len(prefix) :]
    return column_name


def _transform_feinstaub_device_df(df: pd.DataFrame, device: str) -> pd.DataFrame:
    transformed = df.copy()
    transformed.columns = [_normalize_feinstaub_column_name(col, device) for col in transformed.columns]
    transformed = transformed.reset_index().rename(columns={"time": "timestamp"})
    transformed.insert(0, "standort", FEINSTAUB_STANDORTE[device])
    missing = [column for column in FEINSTAUB_COLUMNS if column not in transformed.columns]
    if missing:
        raise ValueError(f"Device {device} is missing Feinstaub columns: {missing}")
    return transformed[FEINSTAUB_COLUMNS]


def _extract_feinstaub_metadata_rows(df: pd.DataFrame, device: str) -> list[dict[str, Any]]:
    rows = []
    tags = getattr(df, "tags", {})
    for source_column, metadata in tags.items():
        rows.append(
            {
                "standort": FEINSTAUB_STANDORTE[device],
                "column": _normalize_feinstaub_column_name(source_column, device),
                "unit": metadata.get("unit"),
                "sensor": metadata.get("sensor"),
                "channel": metadata.get("channel"),
                "title": metadata.get("title"),
            }
        )
    return rows


def _publish_feinstaub() -> None:
    """Upload only new Feinstaub rows as a new file into the FTP folder of dataset 100523.

    Huwise reads only newly added files from an FTP folder source, so every run writes
    its new rows to a uniquely named file and never overwrites one. ``FEINSTAUB_OUTPUT_FILE``
    keeps all rows uploaded so far and decides which rows are new. Without it, the whole
    history is queried and uploaded once as the initial file.
    """
    if not DECENTLAB_API_KEY:
        raise RuntimeError("API_KEY_DECENTLAB is not set")

    uploaded_df = None
    time_filter = ""
    if FEINSTAUB_OUTPUT_FILE.exists():
        uploaded_df = pd.read_csv(FEINSTAUB_OUTPUT_FILE, dtype={"timestamp": str, "standort": str})
        time_filter = f"time > now() - {FEINSTAUB_LOOKBACK}"
    else:
        logging.info("%s not found: querying full Feinstaub history", FEINSTAUB_OUTPUT_FILE)

    transformed_frames: list[pd.DataFrame] = []
    metadata_rows: list[dict[str, Any]] = []

    for device in FEINSTAUB_STANDORTE:
        try:
            df_device = query(
                domain=DECENTLAB_DOMAIN,
                api_key=DECENTLAB_API_KEY,
                time_filter=time_filter,
                device=f"/^{device}$/",
            )
        except ValueError as error:
            if "No series returned" not in str(error):
                raise
            logging.warning("Device %s (%s): no data returned", device, FEINSTAUB_STANDORTE[device])
            continue
        logging.info(
            "Device %s (%s): %s rows, columns: %s",
            device,
            FEINSTAUB_STANDORTE[device],
            len(df_device),
            list(df_device.columns),
        )
        transformed_frames.append(_transform_feinstaub_device_df(df_device, device))
        metadata_rows.extend(_extract_feinstaub_metadata_rows(df_device, device))

    if not transformed_frames:
        logging.info("No Feinstaub data returned, nothing to upload")
        return

    combined_df = pd.concat(transformed_frames, ignore_index=True, sort=False)
    combined_df[FEINSTAUB_PM_COLUMN] = pd.to_numeric(combined_df[FEINSTAUB_PM_COLUMN], errors="coerce")
    zero_or_empty = combined_df[FEINSTAUB_PM_COLUMN].isna() | combined_df[FEINSTAUB_PM_COLUMN].eq(0)
    dropped = int(zero_or_empty.sum())
    if dropped:
        logging.info("Dropped %s Feinstaub rows with empty or 0.0000 %s", dropped, FEINSTAUB_PM_COLUMN)
    combined_df = combined_df.loc[~zero_or_empty].copy()
    combined_df["timestamp"] = combined_df["timestamp"].astype(str)
    combined_df = (
        combined_df.drop_duplicates(["timestamp", "standort"])
        .sort_values(["timestamp", "standort"])
        .reset_index(drop=True)
    )

    metadata_df = pd.DataFrame(metadata_rows)
    metadata_df = metadata_df[metadata_df["column"].isin(FEINSTAUB_COLUMNS)]
    metadata_df = metadata_df.drop_duplicates().sort_values(["column", "standort"]).reset_index(drop=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    metadata_df.to_csv(FEINSTAUB_METADATA_FILE, index=False)

    if uploaded_df is None:
        new_df = combined_df
    else:
        uploaded_keys = pd.MultiIndex.from_frame(uploaded_df[["timestamp", "standort"]])
        is_new = ~pd.MultiIndex.from_frame(combined_df[["timestamp", "standort"]]).isin(uploaded_keys)
        new_df = combined_df.loc[is_new]
    if new_df.empty:
        logging.info("No new Feinstaub rows since last upload")
        return

    FEINSTAUB_INCREMENT_DIR.mkdir(parents=True, exist_ok=True)
    run_stamp = pd.Timestamp.now(tz="UTC").strftime("%Y%m%dT%H%M%SZ")
    increment_file = FEINSTAUB_INCREMENT_DIR / f"100523_feinstaub_{run_stamp}.csv"
    new_df.to_csv(increment_file, index=False)
    logging.info("Wrote %s new Feinstaub rows to %s", len(new_df), increment_file)

    common.ensure_ftp_dir(common.FTP_SERVER, common.FTP_USER, common.FTP_PASS, FEINSTAUB_FTP_FOLDER)
    common.upload_ftp(str(increment_file), remote_path=FEINSTAUB_FTP_FOLDER)
    new_df.to_csv(FEINSTAUB_OUTPUT_FILE, mode="a", header=uploaded_df is None, index=False)
    increment_file.unlink()
    common.publish_ods_dataset_by_id("100523")


def _airdb_value_is_valid(status: str) -> bool:
    """Interpret the 12 AirDB status flags (s0..s11, see docs/TSE_UM_de.pdf, 1.22/3.3.2).

    A value is usable if Wertestatus (s0), Benutzungsstatus (s10) and Löschstatus (s11)
    are ``N`` and the Gültigkeitsstatus (s8) is not ``U`` (ungültig).
    """
    if not isinstance(status, str) or len(status) != 12:
        return False
    return status[0] == "N" and status[10] == "N" and status[11] == "N" and status[8] != "U"


def _fetch_airdb_series(sensor: str, start: str, end: str) -> pd.Series:
    """Fetch one raw (non-aggregated) timeseries via ECS, indexed by interval end (UTC)."""
    response = requests.get(
        f"{AIRDB_BASE_URL}/ecs/v2/tsr",
        params={
            "ts": f"{AIRDB_CHANNEL_PREFIX}:{sensor}:VAL_W@ts",
            "from": start,
            "to": end,
            "format": "csv1",
            "mode": "0",
            "tz": "UTC",
        },
        headers={"x-apikey": AIRDB_API_KEY},
        timeout=300,
    )
    response.raise_for_status()
    if not response.headers.get("content-type", "").startswith("text/csv"):
        raise RuntimeError(f"AirDB error for {sensor}: {response.text[:500]}")

    df = pd.read_csv(
        io.StringIO(response.text),
        sep=";",
        header=None,
        names=["messbeginn", "messende", "wert", "status"],
        dtype={"status": str},
    )
    valid = df["status"].map(_airdb_value_is_valid)
    logging.info("AirDB %s: %s rows, %s invalid/undefined", sensor, len(df), int((~valid).sum()))
    df.loc[~valid, "wert"] = pd.NA
    df["messende"] = pd.to_datetime(df["messende"], format="%d.%m.%Y %H:%M:%S", utc=True)
    df["messbeginn"] = pd.to_datetime(df["messbeginn"], format="%d.%m.%Y %H:%M:%S", utc=True)
    # Keep only regular 10-minute intervals (gap markers span longer periods).
    df = df[(df["messende"] - df["messbeginn"]) == pd.Timedelta(minutes=10)]
    return pd.to_numeric(df.set_index("messende")["wert"], errors="coerce").rename(METEO_SENSORS[sensor])


def _publish_meteo() -> None:
    """Query the Klybeck weather station from AirDB and publish the dataset."""
    if not AIRDB_API_KEY:
        raise RuntimeError("AIRDB_API_KEY is not set")

    end = pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
    series = [_fetch_airdb_series(sensor, AIRDB_START, end) for sensor in METEO_SENSORS]
    meteo_df = pd.concat(series, axis=1).sort_index()
    meteo_df = meteo_df.dropna(how="all")
    meteo_df.index.name = "messende"
    meteo_df = meteo_df.reset_index()
    meteo_df.insert(0, "messbeginn", meteo_df["messende"] - pd.Timedelta(minutes=10))
    for column in ("messbeginn", "messende"):
        meteo_df[column] = meteo_df[column].dt.tz_convert("Europe/Zurich").map(lambda ts: ts.isoformat())

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    meteo_df.to_csv(METEO_OUTPUT_FILE, sep=";", index=False, encoding="utf-8")
    logging.info("Wrote %s rows to %s", len(meteo_df), METEO_OUTPUT_FILE)
    common.update_ftp_and_odsp(str(METEO_OUTPUT_FILE), "aue/luft/", "100532")


def main() -> None:
    """Create and publish the Klybeck air-quality datasets."""
    logging.info("ETL job started")

    if LOCAL_RUN:
        logging.info("LOCAL_RUN=true: skipping SharePoint download, using local files in %s", DATA_ORIG_PATH)
    else:
        fetch_source_file()

    if not SOURCE_FILE.exists():
        raise FileNotFoundError(f"Source file not found: {SOURCE_FILE}")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    source_df = pd.read_excel(SOURCE_FILE, sheet_name=SOURCE_SHEET)
    long_df = _to_long_schema(source_df)
    volatile_params = PASSIVE_PARAMS.union(ACTIVE_PARAMS)
    volatile_df = long_df[long_df["parameter"].isin(volatile_params)].copy()
    dust_df = long_df[long_df["parameter"].isin(DUST_PARAMS)].copy()

    expected_volatile = {
        "Benzol",
        "∑CKW",
        "Naphthalin",
        "Quecksilber",
        "∑Aniline",
        "Nitrobenzol",
        "Phenol",
        "Methylphenole",
    }
    expected_dust = DUST_PARAMS

    missing_volatile = expected_volatile - set(volatile_df["parameter"].unique())
    missing_dust = expected_dust - set(dust_df["parameter"].unique())
    if missing_volatile:
        raise ValueError(f"Missing volatile parameters: {sorted(missing_volatile)}")
    if missing_dust:
        raise ValueError(f"Missing dust parameters: {sorted(missing_dust)}")
    if volatile_df.empty or dust_df.empty:
        raise ValueError("One or both output datasets are empty.")

    volatile_df.to_csv(VOLATILE_OUTPUT_FILE, sep=";", index=False, encoding="utf-8")
    logging.info("Wrote %s rows to %s", len(volatile_df), VOLATILE_OUTPUT_FILE)
    common.update_ftp_and_odsp(str(VOLATILE_OUTPUT_FILE), "aue/luft/", "100525")
    dust_df.to_csv(DUST_OUTPUT_FILE, sep=";", index=False, encoding="utf-8")
    logging.info("Wrote %s rows to %s", len(dust_df), DUST_OUTPUT_FILE)
    common.update_ftp_and_odsp(str(DUST_OUTPUT_FILE), "aue/luft/", "100524")
    _publish_exceedances()
    _publish_planned_measurements()
    _publish_coordinates()
    _publish_texts()
    _publish_feinstaub()
    _publish_meteo()
    logging.info("ETL job completed")


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    logging.info(f"Executing {__file__}...")
    main()
    logging.info("Job successful.")
