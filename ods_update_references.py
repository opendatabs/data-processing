import logging

import common
import pandas as pd
from tqdm import tqdm

# 1) Alle IDs in einem Request holen
response_data = common.get_ods_export("100057", "json", select="dataset_identifier", limit=-1).json()
ids = [id["dataset_identifier"] for id in response_data]

# 2) Metadaten holen und references auslesen
rows = []
# tqdm packt einfach dein Iterable ein
for id in tqdm(ids, desc="Lade Metadaten", unit="Datensatz"):
    metadata = common.get_ods_metadata(common.get_ods_uid_by_id(id))
    if not metadata:
        logging.info(f"No metadata found for ID {id}")
        continue

    # Feld "reference" direkt holen
    logging.info(f"Processing ID {id}")
    ref = (
        metadata.get("default", {}).get("references", {}).get("value")
        or metadata.get("reference")  # falls es in manchen Metadaten flach vorliegt
    )

    rows.append({"ods_ids": id, "reference": ref})
# 3) Speichern
pd.DataFrame(rows).to_excel("ods_refs.xlsx", index=False)
print(f"{len(rows)} Zeilen gespeichert in ods_refs.csv")
