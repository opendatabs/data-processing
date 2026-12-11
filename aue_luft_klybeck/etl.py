import ftplib
import io
import json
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

SOURCE_LOCAL_NAME = "Dashboard_Klybeck.xlsx"
PLANNED_LOCAL_NAME = "Geplante_Messungen.xlsx"
COORDINATES_LOCAL_NAME = "Koordinaten_Messstandorte_Klybeck.xlsx"
EXCEEDANCE_LOCAL_NAME = "Gemessene_Ueberschreitungen.xlsx"
TEXTS_LOCAL_NAME = "Texte.xlsx"

# Map of SharePoint file paths to the local file names we store them under.
SHAREPOINT_FILES = {
    f"{SHAREPOINT_BASE}/Dashboardinhalte/{SOURCE_LOCAL_NAME}": SOURCE_LOCAL_NAME,
    f"{SHAREPOINT_BASE}/Dashboardinhalte/{PLANNED_LOCAL_NAME}": PLANNED_LOCAL_NAME,
    f"{SHAREPOINT_BASE}/Dashboardinhalte/{COORDINATES_LOCAL_NAME}": COORDINATES_LOCAL_NAME,
    f"{SHAREPOINT_BASE}/Dashboardinhalte/{EXCEEDANCE_LOCAL_NAME}": EXCEEDANCE_LOCAL_NAME,
    f"{SHAREPOINT_BASE}/Dashboardinhalte/{TEXTS_LOCAL_NAME}": TEXTS_LOCAL_NAME,
}
SOURCE_FILE = DATA_ORIG_PATH / SOURCE_LOCAL_NAME
SOURCE_SHEET = "DUMMIE-D2_Abfrage-Dashboard (2)"
PLANNED_SOURCE_FILE = DATA_ORIG_PATH / PLANNED_LOCAL_NAME
COORDINATES_SOURCE_FILE = DATA_ORIG_PATH / COORDINATES_LOCAL_NAME
EXCEEDANCE_SOURCE_FILE = DATA_ORIG_PATH / EXCEEDANCE_LOCAL_NAME
TEXTS_SOURCE_FILE = DATA_ORIG_PATH / TEXTS_LOCAL_NAME
TEXTS_SOURCE_SHEET = "Texte"
OUTPUT_DIR = Path("data")

EXCEEDANCE_SHAREPOINT_URL = (
    "https://baselstadt.sharepoint.com/:x:/r/sites/ArG-Transformations-Areale/Freigegebene%20Dokumente/"
    "Klybeck/Immissions%C3%BCberwachung/Dashboard_Klybeck/Dashboardinhalte/Gemessene_Ueberschreitungen.xlsx"
)
EXCEEDANCE_NOTIFIED_FILE = OUTPUT_DIR / "ueberschreitungen_gemeldet.csv"
EXCEEDANCE_KEY_COLUMNS = ["messbeginn", "messende", "standort", "parameter", "art"]
ALERT_STATE_FILE = OUTPUT_DIR / "alarme_gemeldet.json"
STALE_AFTER = pd.Timedelta(days=1)

FEINSTAUB_OUTPUT_FILE = OUTPUT_DIR / "100523_feinstaub_hochgeladen.csv"
FEINSTAUB_INCREMENT_DIR = OUTPUT_DIR / "100523_feinstaub"
FEINSTAUB_FTP_FOLDER = "aue/luft/100523_feinstaub"
FEINSTAUB_LOOKBACK = pd.Timedelta(days=3)
FEINSTAUB_START = pd.Timestamp("2026-10-01", tz="Europe/Zurich")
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
METEO_OUTPUT_FILE = OUTPUT_DIR / "100532_meteo_hochgeladen.csv"
METEO_INCREMENT_DIR = OUTPUT_DIR / "100532_meteo"
METEO_FTP_FOLDER = "aue/luft/100532_meteo"
METEO_LOOKBACK = pd.Timedelta(days=3)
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
    """Query Decentlab PM sensors and upload new rows to the FTP folder of dataset 100523.

    Decentlab returns UTC epoch milliseconds; timestamps are published in Europe/Zurich
    with offset and whole seconds, because Huwise ignores the offset when fractional
    seconds are present.
    """
    if not DECENTLAB_API_KEY:
        raise RuntimeError("API_KEY_DECENTLAB is not set")

    start = _query_start(FEINSTAUB_OUTPUT_FILE, "timestamp", ",", FEINSTAUB_START, FEINSTAUB_LOOKBACK)
    start_utc = start.strftime("%Y-%m-%dT%H:%M:%SZ")
    time_filter = f"time >= '{start_utc}'"
    logging.info("Querying Feinstaub data since %s", start_utc)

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
    combined_df = combined_df.loc[~zero_or_empty & (combined_df["timestamp"] >= FEINSTAUB_START)].copy()
    combined_df["timestamp"] = (
        combined_df["timestamp"].dt.floor("s").dt.tz_convert("Europe/Zurich").map(lambda ts: ts.isoformat())
    )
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

    months = combined_df["timestamp"].str[:7]
    _upload_new_rows(
        df=combined_df,
        key_columns=["timestamp", "standort"],
        months=months,
        state_file=FEINSTAUB_OUTPUT_FILE,
        local_dir=FEINSTAUB_INCREMENT_DIR,
        ftp_folder=FEINSTAUB_FTP_FOLDER,
        dataset_id="100523",
        sep=",",
    )


def _query_start(
    state_file: Path, column: str, sep: str, earliest: pd.Timestamp, lookback: pd.Timedelta
) -> pd.Timestamp:
    """Start (UTC) of the next query: ``earliest`` without ``state_file``, otherwise the
    last uploaded timestamp or ``now - lookback``, whichever is earlier."""
    earliest = earliest.tz_convert("UTC")
    if not state_file.exists():
        return earliest
    uploaded = pd.read_csv(state_file, sep=sep, usecols=[column], dtype=str)[column]
    last = pd.to_datetime(uploaded, format="ISO8601", utc=True).max()
    candidate = pd.Timestamp.now(tz="UTC") - lookback
    if pd.notna(last):
        candidate = min(candidate, last)
    return max(earliest, candidate)


def _clear_ftp_folder(ftp_folder: str) -> None:
    """Delete all files and subfolders inside ``ftp_folder`` (the folder itself stays)."""
    ftp = ftplib.FTP(common.FTP_SERVER)
    ftp.login(common.FTP_USER, common.FTP_PASS)

    def _clear(path: str) -> None:
        for name, facts in list(ftp.mlsd(path, facts=["type"])):
            if name in (".", "..") or facts.get("type") in ("cdir", "pdir"):
                continue
            full = f"{path}/{name}"
            if facts.get("type") == "dir":
                _clear(full)
                ftp.rmd(full)
            else:
                ftp.delete(full)
            logging.info("Deleted %s from FTP", full)

    try:
        _clear(ftp_folder)
    except ftplib.error_perm as error:
        if not str(error).startswith("550"):
            raise
        logging.info("FTP folder %s does not exist yet", ftp_folder)
    finally:
        ftp.quit()


def _upload_new_rows(
    df: pd.DataFrame,
    key_columns: list[str],
    months: pd.Series,
    state_file: Path,
    local_dir: Path,
    ftp_folder: str,
    dataset_id: str,
    sep: str,
) -> None:
    """Upload rows not yet in ``state_file`` as new files into ``<ftp_folder>/<YYYY-MM>/``.

    Huwise reads only newly added files from an FTP folder source, so every run writes
    its new rows to uniquely named files and never overwrites one. ``state_file`` keeps
    all rows uploaded so far; it is appended after each successful upload. Without it,
    the FTP folder is emptied first so that a full re-upload does not create duplicates.
    """
    if not state_file.exists():
        _clear_ftp_folder(ftp_folder)
    else:
        uploaded = pd.read_csv(state_file, sep=sep, usecols=key_columns, dtype=str)
        uploaded_keys = pd.MultiIndex.from_frame(uploaded[key_columns])
        is_new = ~pd.MultiIndex.from_frame(df[key_columns].astype(str)).isin(uploaded_keys)
        df, months = df.loc[is_new], months.loc[is_new]
    if df.empty:
        logging.info("Dataset %s: no new rows since last upload", dataset_id)
        return

    run_stamp = pd.Timestamp.now(tz="UTC").strftime("%Y%m%dT%H%M%SZ")
    common.ensure_ftp_dir(common.FTP_SERVER, common.FTP_USER, common.FTP_PASS, ftp_folder)
    for month, part in df.groupby(months, sort=True):
        month_dir = local_dir / month
        month_dir.mkdir(parents=True, exist_ok=True)
        increment_file = month_dir / f"{dataset_id}_{run_stamp}.csv"
        part.to_csv(increment_file, sep=sep, index=False, encoding="utf-8")
        remote_dir = f"{ftp_folder}/{month}"
        common.ensure_ftp_dir(common.FTP_SERVER, common.FTP_USER, common.FTP_PASS, remote_dir)
        common.upload_ftp(str(increment_file), remote_path=remote_dir)
        part.to_csv(state_file, sep=sep, mode="a", header=not state_file.exists(), index=False, encoding="utf-8")
        increment_file.unlink()
        logging.info("Dataset %s: uploaded %s new rows to %s", dataset_id, len(part), remote_dir)
    common.publish_ods_dataset_by_id(dataset_id)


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
    """Query the Klybeck weather station from AirDB and upload new rows to the FTP folder of 100532.

    Without ``METEO_OUTPUT_FILE`` all data since ``AIRDB_START`` is queried,
    otherwise only the last ``METEO_LOOKBACK``.
    """
    if not AIRDB_API_KEY:
        raise RuntimeError("AIRDB_API_KEY is not set")

    now = pd.Timestamp.now(tz="UTC")
    start = _query_start(METEO_OUTPUT_FILE, "messende", ";", pd.Timestamp(AIRDB_START), METEO_LOOKBACK)
    start_str, end_str = (ts.strftime("%Y-%m-%dT%H:%M:%SZ") for ts in (start, now))
    logging.info("Querying AirDB meteo data since %s", start_str)
    series = [_fetch_airdb_series(sensor, start_str, end_str) for sensor in METEO_SENSORS]
    meteo_df = pd.concat(series, axis=1).sort_index()
    meteo_df = meteo_df.dropna(how="all")
    meteo_df.index.name = "messende"
    meteo_df = meteo_df.reset_index()
    meteo_df.insert(0, "messbeginn", meteo_df["messende"] - pd.Timedelta(minutes=10))
    months = meteo_df["messbeginn"].dt.tz_convert("Europe/Zurich").dt.strftime("%Y-%m")
    for column in ("messbeginn", "messende"):
        meteo_df[column] = meteo_df[column].dt.tz_convert("Europe/Zurich").map(lambda ts: ts.isoformat())

    _upload_new_rows(
        df=meteo_df,
        key_columns=["messende"],
        months=months,
        state_file=METEO_OUTPUT_FILE,
        local_dir=METEO_INCREMENT_DIR,
        ftp_folder=METEO_FTP_FOLDER,
        dataset_id="100532",
        sep=";",
    )


def _send_email(subject: str, text: str) -> bool:
    """Send an e-mail to ``EMAIL_RECEIVERS``; with LOCAL_RUN only log it. Returns True if sent."""
    if LOCAL_RUN:
        logging.info("LOCAL_RUN=true: not sending e-mail %r:\n%s", subject, text)
        return False
    common.send_email(common.email_message(subject=subject, text=text))
    logging.info("Sent e-mail %r", subject)
    return True


def _load_alert_state() -> dict[str, str]:
    if not ALERT_STATE_FILE.exists():
        return {}
    return json.loads(ALERT_STATE_FILE.read_text(encoding="utf-8"))


def _save_alert_state(state: dict[str, str]) -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    ALERT_STATE_FILE.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")


def _update_alerts(active: dict[str, str], prefix: str, subject: str, intro: str) -> None:
    """Send one e-mail for alerts in ``active`` that were not reported yet.

    ``active`` maps alert keys (starting with ``prefix``) to a description. Keys with
    ``prefix`` that are no longer active are removed, so the next problem is reported again.
    """
    state = _load_alert_state()
    resolved = [key for key in state if key.startswith(prefix) and key not in active]
    for key in resolved:
        logging.info("Alert resolved: %s", key)
        del state[key]
    new = {key: text for key, text in active.items() if key not in state}
    if new:
        lines = "\n".join(f"- {text}" for text in new.values())
        text = (
            f"{intro}\n\n{lines}\n\n"
            "Diese Meldung wird pro Problem nur einmal verschickt. Sobald das Problem behoben ist, "
            "wird ein erneutes Auftreten wieder gemeldet.\n\n"
            "Freundliche Grüsse\nIhr automatisierter Open Data Basel-Stadt Python-Job (aue_luft_klybeck)"
        )
        if _send_email(subject, text):
            now = pd.Timestamp.now(tz="Europe/Zurich").isoformat(timespec="seconds")
            state.update({key: now for key in new})
    if new or resolved:
        _save_alert_state(state)


def _last_timestamp(state_file: Path, column: str, sep: str, group_column: str | None = None) -> pd.Series:
    df = pd.read_csv(state_file, sep=sep, usecols=[column] + ([group_column] if group_column else []), dtype=str)
    df[column] = pd.to_datetime(df[column], format="ISO8601", utc=True)
    if group_column:
        return df.groupby(group_column)[column].max()
    return pd.Series({"": df[column].max()})


def _check_stale_data() -> None:
    """Report Feinstaub sensors and the meteo station without new data for ``STALE_AFTER``."""
    now = pd.Timestamp.now(tz="UTC")
    active: dict[str, str] = {}

    def _fmt(ts: pd.Timestamp) -> str:
        return ts.tz_convert("Europe/Zurich").strftime("%d.%m.%Y %H:%M") if pd.notna(ts) else "unbekannt"

    if FEINSTAUB_OUTPUT_FILE.exists():
        last = _last_timestamp(FEINSTAUB_OUTPUT_FILE, "timestamp", ",", "standort")
        for device, standort in FEINSTAUB_STANDORTE.items():
            ts = last.get(standort, pd.NaT)
            if pd.isna(ts) or now - ts > STALE_AFTER:
                active[f"veraltet:feinstaub:{standort}"] = (
                    f"Feinstaub (100523), {standort}: Decentlab-Gerät {device} "
                    f"(Kanal {FEINSTAUB_PM_COLUMN}), letzter Wert {_fmt(ts)}"
                )
    if METEO_OUTPUT_FILE.exists():
        ts = _last_timestamp(METEO_OUTPUT_FILE, "messende", ";").iloc[0]
        if pd.isna(ts) or now - ts > STALE_AFTER:
            active["veraltet:meteo"] = (
                f"Meteodaten (100532), Meteostation Areal Klybeck: AirDB {AIRDB_CHANNEL_PREFIX} "
                f"({', '.join(METEO_SENSORS)}), letzter Wert {_fmt(ts)}"
            )

    _update_alerts(
        active,
        prefix="veraltet:",
        subject="Klybeck Luft: seit über einem Tag keine neuen Daten",
        intro=(
            "Von folgenden Quellen sind seit über einem Tag keine neuen Daten mehr eingetroffen. "
            "Das Dashboard Klybeck zeigt für diese Messungen veraltete Werte:"
        ),
    )


def _run_step(name: str, func, errors: list[str]) -> None:
    """Run one ETL step; report a failure once by e-mail and continue with the next step."""
    try:
        func()
    except Exception as error:
        logging.exception("Step %s failed", name)
        errors.append(name)
        message = f"{name}: {type(error).__name__}: {str(error)[:500]}"
        active = {f"fehler:{name}": message}
    else:
        active = {}
    _update_alerts(
        active,
        prefix=f"fehler:{name}",
        subject=f"Klybeck Luft: Fehler im Schritt «{name}»",
        intro="Ein Schritt des Klybeck-Luft-ETL ist fehlgeschlagen. Die betroffenen Daten werden nicht mehr aktualisiert:",
    )


def _notify_new_exceedances(long_df: pd.DataFrame) -> None:
    """E-mail warn/intervention value exceedances that were not reported yet."""
    df = long_df.copy()
    messwert = pd.to_numeric(df["messwert"], errors="coerce")
    interventionswert = pd.to_numeric(df["interventionswert"], errors="coerce")
    warnwert = pd.to_numeric(df["warnwert"], errors="coerce")
    df["art"] = ""
    df.loc[messwert.notna() & warnwert.notna() & (messwert >= warnwert), "art"] = "Warnwert"
    df.loc[messwert.notna() & interventionswert.notna() & (messwert >= interventionswert), "art"] = (
        "Interventionswert"
    )
    exceedances = df[df["art"] != ""]

    if EXCEEDANCE_NOTIFIED_FILE.exists():
        notified = pd.read_csv(EXCEEDANCE_NOTIFIED_FILE, sep=";", dtype=str).fillna("")
        notified_keys = pd.MultiIndex.from_frame(notified[EXCEEDANCE_KEY_COLUMNS])
        is_new = ~pd.MultiIndex.from_frame(exceedances[EXCEEDANCE_KEY_COLUMNS].astype(str)).isin(notified_keys)
        exceedances = exceedances[is_new]
    if exceedances.empty:
        logging.info("No new exceedances to report")
        return

    exceedances = exceedances.sort_values(["art", "messbeginn", "standort", "parameter"])
    lines = []
    for art, group in exceedances.groupby("art", sort=False):
        lines.append(f"{art}-Überschreitungen ({len(group)}):")
        for row in group.itertuples():
            limit = row.interventionswert if art == "Interventionswert" else row.warnwert
            lines.append(
                f"- {row.standort}, {row.parameter}, {row.messbeginn} bis {row.messende}: "
                f"Messwert {row.messwert} {row.einheit} ({art} {limit} {row.einheit})"
            )
        lines.append("")
    text = (
        "Das Klybeck-Luft-ETL hat in Dashboard_Klybeck.xlsx neue Überschreitungen erkannt:\n\n"
        + "\n".join(lines)
        + "\nBitte tragen Sie die Überschreitungen mit Info und Massnahmen in der Datei "
        f"«{EXCEEDANCE_LOCAL_NAME}» nach:\n{EXCEEDANCE_SHAREPOINT_URL}\n\n"
        "Freundliche Grüsse\nIhr automatisierter Open Data Basel-Stadt Python-Job (aue_luft_klybeck)"
    )
    if _send_email("Klybeck Luft: neue Überschreitungen Warnwert/Interventionswert", text):
        exceedances[EXCEEDANCE_KEY_COLUMNS].to_csv(
            EXCEEDANCE_NOTIFIED_FILE,
            sep=";",
            mode="a",
            header=not EXCEEDANCE_NOTIFIED_FILE.exists(),
            index=False,
            encoding="utf-8",
        )


def _read_source_sheet() -> pd.DataFrame:
    sheet_names = pd.ExcelFile(SOURCE_FILE).sheet_names
    if SOURCE_SHEET not in sheet_names:
        raise ValueError(f"Sheet {SOURCE_SHEET!r} not found in {SOURCE_FILE.name}; available sheets: {sheet_names}")
    return pd.read_excel(SOURCE_FILE, sheet_name=SOURCE_SHEET)


def main() -> None:
    """Create and publish the Klybeck air-quality datasets."""
    logging.info("ETL job started")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    errors: list[str] = []
    _run_step("SharePoint-Dateien", _publish_sharepoint_datasets, errors)
    _run_step("Feinstaub", _publish_feinstaub, errors)
    _run_step("Meteo", _publish_meteo, errors)
    _check_stale_data()
    if errors:
        raise RuntimeError(f"ETL steps failed: {', '.join(errors)}")
    logging.info("ETL job completed")


def _publish_sharepoint_datasets() -> None:
    """Download the SharePoint workbooks and publish the datasets derived from them."""
    if LOCAL_RUN:
        logging.info("LOCAL_RUN=true: skipping SharePoint download, using local files in %s", DATA_ORIG_PATH)
    else:
        fetch_source_file()

    if not SOURCE_FILE.exists():
        raise FileNotFoundError(f"Source file not found: {SOURCE_FILE}")

    source_df = _read_source_sheet()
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
    _notify_new_exceedances(long_df)
    _publish_exceedances()
    _publish_planned_measurements()
    _publish_coordinates()
    _publish_texts()


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    logging.info(f"Executing {__file__}...")
    main()
    logging.info("Job successful.")
