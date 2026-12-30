import logging
import os

import common
import pandas as pd
from tqdm import tqdm

EXCEL_PATH = "rights_to_licenses.xlsx"
OUT_DIR = "out_metadata"
TEMPLATE_NAME = "dcat_ap_ch"

# Mapping: rights -> license.value (terms_*)
RIGHTS_TO_LICENSE = {
    "NonCommercialAllowed-CommercialAllowed-ReferenceNotRequired": "terms_open",
    "NonCommercialAllowed-CommercialAllowed-ReferenceRequired": "terms_by",
    "NonCommercialAllowed-CommercialWithPermission-ReferenceNotRequired": "terms_ask",
    "NonCommercialAllowed-CommercialWithPermission-ReferenceRequired": "terms_by_ask",
}


def pick_visible_rights(dcat_ap_ch):
    """
    Ermittelt den im Portal sichtbaren rights-Wert:
    override=True -> value
    sonst: remote_value (falls vorhanden), sonst value
    """
    rights = dcat_ap_ch.get("rights")
    if not isinstance(rights, dict):
        return None
    orv = rights.get("override_remote_value", False)
    val = rights.get("value")
    rem = rights.get("remote_value")
    if orv is True:
        return val.strip() if isinstance(val, str) and val.strip() else None
    if isinstance(rem, str) and rem.strip():
        return rem.strip()
    if isinstance(val, str) and val.strip():
        return val.strip()
    return None


def main():
    os.makedirs(OUT_DIR, exist_ok=True)

    ids = common.get_ods_dataset_ids()
    # Testlauf: nur bestimmte IDs
    # ids = ['100366']
    logging.info(f"{len(ids)} IDs geladen.")

    rows = []  # Excel: id | Rechte | License
    for ds_id in tqdm(ids, desc="Verarbeite Datensätze", unit="DS", total=len(ids)):
        logging.info(f"Verarbeite {ds_id}...")

        # 1) komplettes Template laden
        try:
            dataset_uid = common.get_ods_uid_by_id(ds_id)
            template = common.get_ods_metadata(dataset_uid, template=TEMPLATE_NAME)
        except Exception as e:
            logging.warning(f"{ds_id}: Template konnte nicht geladen werden: {e}")
            rows.append({"id": ds_id, "Rechte": None, "License": None})
            continue

        if not isinstance(template, dict):
            logging.warning(f"{ds_id}: {TEMPLATE_NAME} nicht als dict - übersprungen.")
            rows.append({"id": ds_id, "Rechte": None, "License": None})
            continue

        # 2) sichtbaren rights-Wert lesen
        rights_val = pick_visible_rights(template)

        # 3) Mapping -> license.value
        license_value = RIGHTS_TO_LICENSE.get(rights_val) if rights_val else None

        if license_value:
            # 4) Nur das license-Feld im Template anfassen; Rest unverändert lassen
            license_obj = template.get("license")
            if not isinstance(license_obj, dict):
                license_obj = {}
            license_obj["value"] = license_value

            # Wir setzen explizit override_remote_value=True, damit der Wert sichtbar greift
            license_obj["override_remote_value"] = True
            template["license"] = license_obj

            # 5) Template zurückschreiben
            try:
                common.set_ods_metadata(dataset_uid, template, template=TEMPLATE_NAME)
                common.publish_ods_dataset(dataset_uid)
            except Exception as e:
                logging.info(f"[{ds_id}] Fehler beim Speichern des Templates: {e}")
        else:
            logging.info(f"[{ds_id}] Kein Mapping für rights='{rights_val}' – license unverändert.")

        # 6) Excel-Reportzeile
        rows.append({"id": ds_id, "Rechte": rights_val, "License": license_value})

    # 7) Excel-Report schreiben
    pd.DataFrame(rows, columns=["id", "Rechte", "License"]).to_excel(EXCEL_PATH, index=False)
    logging.info(f"Fertig. Excel: {EXCEL_PATH}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG, format="%(levelname)s: %(message)s")
    logging.info("Starting...")
    main()
    logging.info("Job completed successfully!")
