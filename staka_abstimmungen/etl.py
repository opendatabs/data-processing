import glob
import logging
import os
import re
import smtplib
import sys
import tempfile
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import common
import common.change_tracking as ct
import pandas as pd
from common import EMAIL_RECEIVERS, EMAIL_SERVER
from dotenv import load_dotenv
from etl_details import (
    apply_vote_consistency_rules as apply_details_vote_consistency_rules,
)
from etl_details import (
    calculate_details,
    detect_physical_urne_warnings,
    merge_zero_urnen,
)
from etl_kennzahlen import apply_vote_consistency_rules as apply_kennzahlen_vote_consistency_rules
from etl_kennzahlen import calculate_kennzahlen

load_dotenv()

FTP_BASE_PATH = "wahlen_abstimmungen"
FTP_DIR_DETAILS_TEST = f"{FTP_BASE_PATH}/100343_abstimmungen_details_test"
FTP_DIR_KENNZ_TEST = f"{FTP_BASE_PATH}/100344_abstimmungen_kennzahlen_test"
FTP_DIR_DETAILS_PUBLIC = f"{FTP_BASE_PATH}/100345_abstimmungen_details"
FTP_DIR_KENNZ_PUBLIC = f"{FTP_BASE_PATH}/100346_abstimmungen_kennzahlen"

HASH_DIR_TEST = os.path.join("change_tracking", "test")
HASH_DIR_PUBLIC = os.path.join("change_tracking", "public")

COLUMNS_VORLAGE = [
    "abst_datum",
    "abst_id",
    "abst_titel",
    "abst_id_titel",
    "abst_art",
    "gemein_id",
    "gemein_name",
]
COLUMNS_RESULTS = [
    "eingel_anz",
    "leer_anz",
    "unguelt_anz",
    "guelt_anz",
    "ja_anz",
    "nein_anz",
    "anteil_ja_stimmen",
    "abst_typ",
    "gege_ja_anz",
    "gege_nein_anz",
    "sti_initiative_anz",
    "sti_gegenvorschlag_anz",
    "gege_anteil_ja_stimmen",
    "sti_anteil_init_stimmen",
    "init_oga_anz",
    "gege_oga_anz",
    "sti_oga_anz",
]
COLUMNS_DETAILS = COLUMNS_VORLAGE + ["wahllok_id", "wahllok_name", "id", "result_art", "stimmr_anz"] + COLUMNS_RESULTS
COLUMNS_KENNZ = (
    COLUMNS_VORLAGE
    + [
        "id",
        "result_art",
        "stimmber_anz",
        "stimmber_anz_m",
        "stimmber_anz_f",
        "stimmr_anz",
        "durchschn_stimmbet_pro_abst_art",
        "durchschn_briefl_ant_pro_abst_art",
        "anz_elektr_pro_abst_art",
    ]
    + COLUMNS_RESULTS
)


INTERNAL_COLUMN_NAMES = {
    name.lower(): name
    for name in [
        "Abst_Datum",
        "Abst_Titel",
        "Wahllok_name",
        "Guelt_Anz",
        "Ja_Anz",
        "Nein_Anz",
        "Gege_Ja_Anz",
        "Gege_Nein_Anz",
        "Sti_Initiative_Anz",
        "Sti_Gegenvorschlag_Anz",
        "gege_anteil_ja_Stimmen",
    ]
}


def read_csv_internal(file_name):
    return pd.read_csv(file_name).rename(columns=lambda c: INTERNAL_COLUMN_NAMES.get(c, c))


def standardize_columns(df, columns):
    merged = {}
    for col in df.columns:
        key = col.lower()
        merged[key] = df[col] if key not in merged else merged[key].combine_first(df[col])
    df_std = pd.DataFrame(merged, index=df.index).reindex(columns=columns)
    if "abst_id_titel" in df_std.columns:
        id_titel = df_std["abst_id"].astype("string") + ": " + df_std["abst_titel"].astype("string")
        df_std["abst_id_titel"] = df_std["abst_id_titel"].fillna(id_titel)
    for col in df_std.columns:
        if col.endswith("_anz") or col.endswith("_id"):
            values = pd.to_numeric(df_std[col], errors="coerce")
            if values.dropna().mod(1).eq(0).all():
                df_std[col] = values.round().astype("Int64")
    if "id" in df_std.columns:
        if "wahllok_id" in df_std.columns:
            location_id = df_std["wahllok_id"].astype("string")
        else:
            location_id = df_std["gemein_id"].astype("string").str.zfill(2)
        df_std["id"] = (
            df_std["abst_datum"].astype("string")
            + "_"
            + df_std["abst_id"].astype("string").str.zfill(2)
            + "_"
            + location_id
        )
    return df_std


def write_csv(df, file_name, columns):
    standardize_columns(df, columns).to_csv(file_name, index=False, encoding="utf-8", sep=",")


def main(archive=False):
    logging.info(f"Uploading all past Abstimmungen to the FTP folders? {archive}")
    if archive:
        import etl_archiv

        merged_urnen = etl_archiv.main()
        push_past_abstimmungen_to_ods(merged_urnen)
        return
    logging.info("Reading control.csv...")
    df = pd.read_csv(
        os.path.join("data", "control.csv"),
        sep=";",
        parse_dates=["Ignore_changes_before", "Embargo", "Ignore_changes_after"],
    )
    active_abst = df.query("Active == True").copy(deep=True)
    active_active_size = active_abst.Active.size
    what_changed = {
        "updated_ods_datasets": [],
        "send_update_email": False,
        "privacy_warnings": [],
        "merged_urnen": [],
    }
    if active_active_size == 1:
        abst_date = active_abst.Abstimmungs_datum[0]
        logging.info(f"Processing Abstimmung for date {abst_date}...")
        do_process, make_live_public = check_embargos(active_abst, active_active_size)
        logging.info(f"Should we check for changes in data files now? {do_process}")
        if do_process:
            active_files = find_data_files_for_active_abst(active_abst)
            data_files_changed = have_data_files_changed(active_files)
            logging.info(f"Have the data files changed? {data_files_changed}. ")
            logging.info(f"Is it time to make live datasets public? {make_live_public}. ")
            if data_files_changed or make_live_public:
                details_file, kennz_file, privacy_warnings, merged_urnen = calculate_and_export(active_files)
                if upload_ftp_if_changed(details_file, FTP_DIR_DETAILS_TEST, HASH_DIR_TEST):
                    add_updated_dataset(what_changed, "100343")
                if upload_ftp_if_changed(kennz_file, FTP_DIR_KENNZ_TEST, HASH_DIR_TEST):
                    add_updated_dataset(what_changed, "100344")
                for file in active_files:
                    ct.update_hash_file(os.path.join("data", file))

                if make_live_public:
                    what_changed = make_datasets_public(active_files, what_changed)
                    if upload_ftp_if_changed(details_file, FTP_DIR_DETAILS_PUBLIC, HASH_DIR_PUBLIC):
                        add_updated_dataset(what_changed, "100345")
                    if upload_ftp_if_changed(kennz_file, FTP_DIR_KENNZ_PUBLIC, HASH_DIR_PUBLIC):
                        add_updated_dataset(what_changed, "100346")
                if len(what_changed["updated_ods_datasets"]) > 0:
                    for ods_id in what_changed["updated_ods_datasets"]:
                        common.publish_ods_dataset_by_id(ods_id)
                    what_changed["privacy_warnings"].extend(privacy_warnings)
                    what_changed["merged_urnen"].extend(merged_urnen)
                    send_update_email(what_changed)
                else:
                    logging.info("No changes in the output datasets, no email sent.")

    elif active_active_size == 0:
        logging.info("No active Abstimmung, nothing to do for the moment. ")
    elif active_active_size > 1:
        raise NotImplementedError("Only one Abstimmung must be active at any time!")
    logging.info("Job Successful!")


def push_past_abstimmungen_to_ods(merged_urnen=None):
    merged_urnen = list(merged_urnen or [])
    path_data_processing_output = os.path.join("data", "data-processing-output")
    files_details = glob.glob(os.path.join(path_data_processing_output, "Abstimmungen_Details_??????????.csv"))
    files_details = filter_files_by_date(files_details)
    files_kennz = glob.glob(os.path.join(path_data_processing_output, "Abstimmungen_??????????.csv"))
    files_kennz = filter_files_by_date(files_kennz)
    privacy_warnings = []
    today = datetime.now().date()
    with tempfile.TemporaryDirectory() as tmp_dir:
        for file in files_details:
            df_details = read_csv_internal(file)
            has_counterproposal = "Sti_Gegenvorschlag_Anz" in df_details.columns
            apply_details_vote_consistency_rules(df_details, has_counterproposal=has_counterproposal)
            df_details = merge_zero_urnen(df_details, merged_urnen)
            privacy_warnings.extend(detect_physical_urne_warnings(df_details))
            tmp_file = os.path.join(tmp_dir, os.path.basename(file))
            write_csv(df_details, tmp_file, COLUMNS_DETAILS)
            common.upload_ftp(tmp_file, remote_path=FTP_DIR_DETAILS_TEST)
            if parse_date_from_filename(file) < today:
                common.upload_ftp(tmp_file, remote_path=FTP_DIR_DETAILS_PUBLIC)
        for file in files_kennz:
            df_kennz = read_csv_internal(file)
            has_counterproposal = "Sti_Gegenvorschlag_Anz" in df_kennz.columns
            apply_kennzahlen_vote_consistency_rules(df_kennz, has_counterproposal=has_counterproposal)
            tmp_file = os.path.join(tmp_dir, os.path.basename(file))
            write_csv(df_kennz, tmp_file, COLUMNS_KENNZ)
            common.upload_ftp(tmp_file, remote_path=FTP_DIR_KENNZ_TEST)
            if parse_date_from_filename(file) < today:
                common.upload_ftp(tmp_file, remote_path=FTP_DIR_KENNZ_PUBLIC)
    ods_ids = ["100343", "100344", "100345", "100346"]
    for ods_id in ods_ids:
        common.publish_ods_dataset_by_id(ods_id)
    send_update_email(
        {
            "updated_ods_datasets": ods_ids,
            "send_update_email": False,
            "privacy_warnings": privacy_warnings,
            "merged_urnen": merged_urnen,
        }
    )


def parse_date_from_filename(filename):
    # Extract date from filename assuming format 'YYYY-MM-DD'
    match = re.search(r"\d{4}-\d{2}-\d{2}", filename)
    if match:
        return datetime.strptime(match.group(), "%Y-%m-%d").date()
    return None


def filter_files_by_date(files):
    # Get today's date
    today = datetime.now().date()
    # Filter out files with a date in the future
    return [file for file in files if parse_date_from_filename(file) and parse_date_from_filename(file) <= today]


def format_count(value):
    number = pd.to_numeric(value, errors="coerce")
    return str(int(number)) if pd.notna(number) and float(number).is_integer() else str(value)


def send_update_email(what_changed):
    text = ""
    if len(what_changed["updated_ods_datasets"]) > 0:
        what_changed["send_update_email"] = True
        text += "Updated Huwise Datasets: \n"
        for ods_id in what_changed["updated_ods_datasets"]:
            text += f"- {ods_id}: https://data.bs.ch/explore/dataset/{ods_id} \n"
    merged_urnen = what_changed.get("merged_urnen", [])
    if len(merged_urnen) > 0:
        text += "\nMerged polling places (physical polling place with Ja=0 or Nein=0): \n"
        for merge in merged_urnen:
            text += (
                f"- {merge['Abst_Datum']} | {merge['Abst_Titel']} | {merge['Zero_Wahllok_name']} "
                f"(Ja={format_count(merge['Ja_Anz'])}, Nein={format_count(merge['Nein_Anz'])}) "
                f"merged with {merge['Target_Wahllok_name']} "
                f"-> {merge['New_Wahllok_name']}\n"
            )
    privacy_warnings = what_changed.get("privacy_warnings", [])
    if len(privacy_warnings) > 0:
        what_changed["send_update_email"] = True
        text += "\nPrivacy warning (physical polling place with Gueltig > 0 and Ja=0 or Nein=0): \n"
        for warning in privacy_warnings:
            text += (
                f"- {warning['Abst_Datum']} | {warning['Abst_Titel']} | {warning['Wahllok_name']} "
                f"(Gueltig={warning['Guelt_Anz']}, Ja={warning['Ja_Anz']}, Nein={warning['Nein_Anz']})\n"
            )
    logging.info(f"Is it time to send an update email? {what_changed['send_update_email']}")
    if what_changed["send_update_email"]:
        text += "\n\nKind regards, \nYour automated Open Data Basel-Stadt Python Job"
        msg = common.email_message(
            subject="Abstimmungen: Updates have been automatically pushed to Huwise",
            text=text,
        )
        host = EMAIL_SERVER
        smtp = smtplib.SMTP(host)
        smtp.sendmail(from_addr="opendata@bs.ch", to_addrs=EMAIL_RECEIVERS, msg=msg.as_string())
        smtp.quit()
        logging.info("Update email sent: ")
        logging.info(text)
    return what_changed["send_update_email"], text


def make_datasets_public(active_files, what_changed):
    vorlage_in_filename = [f for f in active_files if "Vorlage" in f]
    logging.info(
        f'Number of data files with "Vorlage" in the filename: {len(vorlage_in_filename)}. If 0: pushing data to public datasets.'
    )
    if len(vorlage_in_filename) == 0:
        for ods_id in ["100345", "100346"]:
            policy_changed, r = common.ods_set_general_access_policy(ods_id, False)
            if policy_changed:
                add_updated_dataset(what_changed, ods_id)
    return what_changed


def add_updated_dataset(what_changed, ods_id):
    if ods_id not in what_changed["updated_ods_datasets"]:
        what_changed["updated_ods_datasets"].append(ods_id)


def calculate_and_export(active_files):
    details_abst_date, df_details, privacy_warnings, merged_urnen = calculate_details(
        active_files, return_warnings=True
    )
    details_file = os.path.join("data", "data-processing-output", f"Abstimmungen_Details_{details_abst_date}.csv")
    print(f"Exporting to {details_file}...")
    write_csv(df_details, details_file, COLUMNS_DETAILS)

    kennz_abst_date, df_kennz = calculate_kennzahlen(active_files)
    kennz_file = os.path.join("data", "data-processing-output", f"Abstimmungen_{kennz_abst_date}.csv")
    print(f"Exporting to {kennz_file}...")
    write_csv(df_kennz, kennz_file, COLUMNS_KENNZ)
    return details_file, kennz_file, privacy_warnings, merged_urnen


def have_data_files_changed(active_files):
    data_files_changed = False
    for file in active_files:
        if ct.has_changed(os.path.join("data", file)):
            data_files_changed = True
    logging.info(f"Are there any changes in the active data files? {data_files_changed}.")
    return data_files_changed


def find_data_files_for_active_abst(active_abst):
    data_files = get_latest_data_files()
    abst_datum_string = active_abst.Abstimmungs_datum[0].replace("-", "")
    active_files = [f for f in data_files if abst_datum_string in f]
    logging.info(f"We have {len(active_files)} data files for the current Abstimmung: {active_files}. ")
    return active_files


def check_embargos(active_abst, active_active_size):
    logging.info(f"Found {active_active_size} active Abstimmung.")
    for column in ["Ignore_changes_before", "Embargo", "Ignore_changes_after"]:
        active_abst[column] = active_abst[column].dt.tz_localize("Europe/Zurich")
    now_in_switzerland = datetime.now(timezone.utc).astimezone(ZoneInfo("Europe/Zurich"))
    do_process = active_abst.Ignore_changes_before[0] <= now_in_switzerland < active_abst.Ignore_changes_after[0]
    make_live_public = active_abst.Embargo[0] <= now_in_switzerland < active_abst.Ignore_changes_after[0]
    return do_process, make_live_public


def upload_ftp_if_changed(file_name, remote_path, hash_dir):
    has_changed = ct.has_changed(file_name, hash_file_dir=hash_dir)
    if has_changed:
        common.upload_ftp(file_name, remote_path=remote_path)
        ct.update_hash_file(file_name, ct.get_check_file(file_name, hash_dir))
    return has_changed


def get_latest_data_files():
    data_file_names = []
    for vote_type in ["EID", "KAN"]:
        file_list = glob.glob(os.path.join("data", f"*{vote_type}*.xls*"))
        file_list = [f for f in file_list if not os.path.basename(f).startswith("~$")]
        if len(file_list) > 0:
            latest_file = max(file_list, key=os.path.getmtime)
            data_file_names.append(os.path.basename(latest_file))
    return data_file_names


if __name__ == "__main__":
    print(f"Executing {__file__}...")
    main(archive="--archive" in sys.argv)
