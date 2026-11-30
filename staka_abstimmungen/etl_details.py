import glob
import os
import re

import common
import dateparser
import numpy as np
import pandas as pd

PHYSICAL_URNE_WAHLLOKALE = {
    "Bahnhof SBB",
    "Bettingen Gemeindehaus",
    "Polizeiwache Clara",
    "Kleinbasel",
    "Rathaus",
    "Riehen Gemeindehaus",
}


def get_latest_data_files():
    data_file_names = []
    for vote_type in ["EID", "KAN"]:
        file_list = glob.glob(os.path.join("data", f"*{vote_type}*.xls*"))
        file_list = [f for f in file_list if not os.path.basename(f).startswith("~$")]
        if len(file_list) > 0:
            latest_file = max(file_list, key=os.path.getmtime)
            data_file_names.append(os.path.basename(latest_file))
    return data_file_names


def get_counterproposal_column(columns):
    normalized_targets = {"gegenvorschlag", "gegenentwurf"}
    for column in columns:
        normalized_column = re.sub(r"[\s\-]+", "", str(column)).lower()
        if normalized_column in normalized_targets:
            return column
    return None


def has_counterproposal(abst_title, columns):
    title_lower = abst_title.lower()
    if "gegenvorschlag" in title_lower or "gegenentwurf" in title_lower:
        return True
    return get_counterproposal_column(columns) is not None


def set_elektronisch_as_to_na_if_all_zero(df):
    mask = df["Wahllok_name"] == "Elektronisch Stimmende AS"
    if not mask.any():
        return

    numeric_cols = [
        "Stimmr_Anz",
        "Eingel_Anz",
        "Leer_Anz",
        "Unguelt_Anz",
        "Guelt_Anz",
        "Ja_Anz",
        "Nein_Anz",
        "Gege_Ja_Anz",
        "Gege_Nein_Anz",
        "Sti_Initiative_Anz",
        "Sti_Gegenvorschlag_Anz",
        "Init_OGA_Anz",
        "Gege_OGA_Anz",
        "Sti_OGA_Anz",
        "anteil_ja_stimmen",
        "gege_anteil_ja_Stimmen",
        "sti_anteil_init_stimmen",
    ]
    existing_numeric_cols = [col for col in numeric_cols if col in df.columns]
    if len(existing_numeric_cols) == 0:
        return

    values = df.loc[mask, existing_numeric_cols].apply(pd.to_numeric, errors="coerce")
    if values.fillna(0).eq(0).all().all():
        df.loc[mask, existing_numeric_cols] = pd.NA


def normalize_vote_pair(df, valid_col, yes_col, no_col, ratio_col=None):
    if valid_col not in df.columns or yes_col not in df.columns or no_col not in df.columns:
        return

    valid_values = pd.to_numeric(df[valid_col], errors="coerce")
    yes_values = pd.to_numeric(df[yes_col], errors="coerce")
    no_values = pd.to_numeric(df[no_col], errors="coerce")

    no_valid_votes = valid_values.isna() | (valid_values <= 0)
    has_valid_votes = valid_values > 0

    yes_values.loc[no_valid_votes] = pd.NA
    no_values.loc[no_valid_votes] = pd.NA
    yes_values.loc[has_valid_votes] = yes_values.loc[has_valid_votes].fillna(0)
    no_values.loc[has_valid_votes] = no_values.loc[has_valid_votes].fillna(0)

    df[yes_col] = yes_values
    df[no_col] = no_values

    if ratio_col is not None and ratio_col in df.columns:
        ratio_values = pd.to_numeric(df[ratio_col], errors="coerce")
        ratio_values.loc[no_valid_votes] = pd.NA
        denominator = yes_values + no_values
        ratio_values.loc[has_valid_votes & (denominator > 0)] = (
            yes_values.loc[has_valid_votes & (denominator > 0)] / denominator.loc[has_valid_votes & (denominator > 0)]
        )
        ratio_values.loc[has_valid_votes & (denominator <= 0)] = pd.NA
        df[ratio_col] = ratio_values


def apply_vote_consistency_rules(df, has_counterproposal):
    normalize_vote_pair(df, "Guelt_Anz", "Ja_Anz", "Nein_Anz", "anteil_ja_stimmen")
    if has_counterproposal:
        normalize_vote_pair(df, "Guelt_Anz", "Gege_Ja_Anz", "Gege_Nein_Anz", "gege_anteil_ja_Stimmen")
        normalize_vote_pair(
            df,
            "Guelt_Anz",
            "Sti_Initiative_Anz",
            "Sti_Gegenvorschlag_Anz",
            "sti_anteil_init_stimmen",
        )


def clear_counterproposal_fields_for_non_counterproposal(df, has_counterproposal):
    if has_counterproposal:
        return
    counterproposal_cols = [
        "Gege_Ja_Anz",
        "Gege_Nein_Anz",
        "Sti_Initiative_Anz",
        "Sti_Gegenvorschlag_Anz",
        "gege_anteil_ja_Stimmen",
        "sti_anteil_init_stimmen",
        "Init_OGA_Anz",
        "Gege_OGA_Anz",
        "Sti_OGA_Anz",
    ]
    for col in counterproposal_cols:
        if col in df.columns:
            df[col] = pd.NA


BASEL_URNEN = ["Rathaus", "Bahnhof SBB", "Polizeiwache Clara", "Kleinbasel"]
GEMEINDE_URNEN = {
    "Bettingen Gemeindehaus": (
        "Bettingen",
        ["Bettingen briefl. & elektr. Stimmende (Total)", "Bettingen brieflich Stimmende"],
    ),
    "Riehen Gemeindehaus": (
        "Riehen",
        ["Riehen briefl. & elektr. Stimmende (Total)", "Riehen brieflich Stimmende"],
    ),
}
RATIO_COLUMNS = [
    ("anteil_ja_stimmen", "ja_anz", "nein_anz"),
    ("gege_anteil_ja_stimmen", "gege_ja_anz", "gege_nein_anz"),
    ("sti_anteil_init_stimmen", "sti_initiative_anz", "sti_gegenvorschlag_anz"),
]


def _find_column(df, name):
    for col in df.columns:
        if col.lower() == name:
            return col
    return None


def _has_zero_yes_or_no(row, col_guelt, col_ja, col_nein):
    guelt, ja, nein = (pd.to_numeric(row[c], errors="coerce") for c in (col_guelt, col_ja, col_nein))
    return pd.notna(guelt) and guelt > 0 and ((pd.notna(ja) and ja == 0) or (pd.notna(nein) and nein == 0))


def _merge_rows(df, target_idx, source_idx, new_name, col_name):
    anz_cols = [c for c in df.columns if c.lower().endswith("_anz")]
    for col in anz_cols:
        values = pd.to_numeric(df.loc[[target_idx, source_idx], col], errors="coerce")
        df.at[target_idx, col] = values.sum(min_count=1)
    for ratio, yes, no in RATIO_COLUMNS:
        col_ratio, col_yes, col_no = (_find_column(df, n) for n in (ratio, yes, no))
        if col_ratio and col_yes and col_no:
            yes_val = pd.to_numeric(df.at[target_idx, col_yes], errors="coerce")
            no_val = pd.to_numeric(df.at[target_idx, col_no], errors="coerce")
            total = yes_val + no_val
            df.at[target_idx, col_ratio] = yes_val / total if pd.notna(total) and total > 0 else pd.NA
    df.at[target_idx, col_name] = new_name
    return df.drop(index=source_idx)


def merge_zero_urnen(df, merged_urnen=None):
    col_name, col_guelt, col_ja, col_nein = (
        _find_column(df, n) for n in ("wahllok_name", "guelt_anz", "ja_anz", "nein_anz")
    )
    if None in (col_name, col_guelt, col_ja, col_nein):
        return df
    if merged_urnen is None:
        merged_urnen = []
    col_datum, col_titel = (_find_column(df, n) for n in ("abst_datum", "abst_titel"))
    group_cols = [c for c in (_find_column(df, n) for n in ("abst_datum", "abst_id", "result_art")) if c]
    df = df.reset_index(drop=True)
    for col in [
        c
        for c in df.columns
        if c.lower().endswith("_anz") or c.lower().startswith(("anteil", "gege_anteil", "sti_anteil"))
    ]:
        df[col] = df[col].astype(object)

    merged_parts = []
    for _, group in df.groupby(group_cols, sort=False, dropna=False):
        merged_parts.append(
            _merge_zero_urnen_in_vote(group, col_name, col_guelt, col_ja, col_nein, col_datum, col_titel, merged_urnen)
        )
    return pd.concat(merged_parts, ignore_index=True) if merged_parts else df


def _merge_zero_urnen_in_vote(group, col_name, col_guelt, col_ja, col_nein, col_datum, col_titel, merged_urnen):
    def is_zero(idx):
        return _has_zero_yes_or_no(group.loc[idx], col_guelt, col_ja, col_nein)

    def record(zero_idx, target_idx, new_name):
        row = group.loc[zero_idx]
        merged_urnen.append(
            {
                "Abst_Datum": row[col_datum] if col_datum else "",
                "Abst_Titel": row[col_titel] if col_titel else "",
                "Zero_Wahllok_name": row[col_name],
                "Target_Wahllok_name": group.at[target_idx, col_name],
                "New_Wahllok_name": new_name,
                "Ja_Anz": row[col_ja],
                "Nein_Anz": row[col_nein],
            }
        )

    for urne, (new_name, targets) in GEMEINDE_URNEN.items():
        urne_idx = group.index[group[col_name] == urne]
        if len(urne_idx) == 0 or not is_zero(urne_idx[0]):
            continue
        target_idx = next((group.index[group[col_name] == t][0] for t in targets if (group[col_name] == t).any()), None)
        if target_idx is not None:
            record(urne_idx[0], target_idx, new_name)
            group = _merge_rows(group, target_idx, urne_idx[0], new_name, col_name)

    members = {idx: [group.at[idx, col_name]] for idx in group.index if group.at[idx, col_name] in BASEL_URNEN}
    changed = True
    while changed:
        changed = False
        for idx in list(members):
            if not is_zero(idx):
                continue
            names = members[idx]
            preferred = ["Rathaus"] if "Rathaus" not in names else ["Bahnhof SBB"] + BASEL_URNEN
            target_idx = next(
                (other for name in preferred for other in members if other != idx and name in members[other]),
                None,
            )
            if target_idx is None:
                continue
            combined = sorted(members[target_idx] + names, key=BASEL_URNEN.index)
            keep_idx, drop_idx = (target_idx, idx) if "Rathaus" in members[target_idx] else (idx, target_idx)
            record(idx, target_idx, " + ".join(combined))
            group = _merge_rows(group, keep_idx, drop_idx, " + ".join(combined), col_name)
            members[keep_idx] = combined
            del members[drop_idx]
            changed = True
            break
    return group


def detect_physical_urne_warnings(df):
    required_columns = {"Wahllok_name", "Abst_Datum", "Abst_Titel", "Guelt_Anz", "Ja_Anz", "Nein_Anz"}
    if not required_columns.issubset(df.columns):
        return []

    warnings = []
    for _, row in df.iterrows():
        wahllok_name = row["Wahllok_name"]
        if not set(str(wahllok_name).split(" + ")).issubset(PHYSICAL_URNE_WAHLLOKALE):
            continue

        guelt = pd.to_numeric(pd.Series([row["Guelt_Anz"]]), errors="coerce").iloc[0]
        ja = pd.to_numeric(pd.Series([row["Ja_Anz"]]), errors="coerce").iloc[0]
        nein = pd.to_numeric(pd.Series([row["Nein_Anz"]]), errors="coerce").iloc[0]
        if pd.notna(guelt) and guelt > 0 and ((pd.notna(ja) and ja == 0) or (pd.notna(nein) and nein == 0)):
            warnings.append(
                {
                    "Abst_Datum": row["Abst_Datum"],
                    "Abst_Titel": row["Abst_Titel"],
                    "Wahllok_name": wahllok_name,
                    "Guelt_Anz": guelt,
                    "Ja_Anz": ja,
                    "Nein_Anz": nein,
                }
            )
    return warnings


def main():
    data_file_names = get_latest_data_files()
    if len(data_file_names) < 2:
        raise FileNotFoundError("Could not find both EID and KAN result files in data/.")
    abst_date, concatenated_df = calculate_details(data_file_names)

    export_file_name = os.path.join("data", "data-processing-output", f"Abstimmungen_Details_{abst_date}.csv")
    print(f"Exporting to {export_file_name}...")
    concatenated_df.to_csv(export_file_name, index=False)

    common.upload_ftp(export_file_name, remote_path="wahlen_abstimmungen/abstimmungen")
    print("Job successful!")


def calculate_details(data_file_names, return_warnings=False):
    abst_date = ""
    appended_data = []
    privacy_warnings = []
    print(f"Starting to work with data file(s) {data_file_names}...")
    columns_to_keep = [
        "Wahllok_name",
        "Stimmr_Anz",
        "Eingel_Anz",
        "Leer_Anz",
        "Unguelt_Anz",
        "Guelt_Anz",
        "Ja_Anz",
        "Nein_Anz",
        "Abst_Titel",
        "Abst_Art",
        "Abst_Datum",
        "Result_Art",
        "Abst_ID",
        "anteil_ja_stimmen",
        "abst_typ",
    ]
    for data_file_name in data_file_names:
        import_file_name = os.path.join("data", data_file_name)
        print(f"Reading dataset from {import_file_name} to retrieve sheet names...")
        sheets = pd.read_excel(import_file_name, sheet_name=None, skiprows=4, index_col=None)
        dat_sheet_names = []
        print('Determining "DAT n" sheets...')
        for key in sheets:
            if key.startswith("DAT "):
                dat_sheet_names.append(key)

        valid_wahllokale = [
            "Bahnhof SBB",
            "Rathaus",
            "Polizeiwache Clara",
            "Basel brieflich Stimmende",
            "Riehen Gemeindehaus",
            "Riehen brieflich Stimmende",
            "Bettingen Gemeindehaus",
            "Bettingen brieflich Stimmende",
            "Persönlich an der Urne Stimmende AS",
            "Brieflich Stimmende AS",
        ]

        # from 2023-06-18 onwards "Basel brieflich Stimmende" becomes "Basel briefl. & elektr. Stimmende (Total)"
        valid_wahllokale_ab_20230618 = [
            "Bahnhof SBB",
            "Rathaus",
            "Polizeiwache Clara",
            "Basel briefl. & elektr. Stimmende (Total)",
            "Riehen Gemeindehaus",
            "Riehen briefl. & elektr. Stimmende (Total)",
            "Bettingen Gemeindehaus",
            "Bettingen briefl. & elektr. Stimmende (Total)",
            "Persönlich an der Urne Stimmende AS",
            "Brieflich Stimmende AS",
            "Elektronisch Stimmende AS",
        ]

        # from 2025-09-01 onwards Kleinbasel as separate Wahllokal
        valid_wahllokale_ab_20250901 = [
            "Bahnhof SBB",
            "Rathaus",
            "Kleinbasel",
            "Basel briefl. & elektr. Stimmende (Total)",
            "Riehen Gemeindehaus",
            "Riehen briefl. & elektr. Stimmende (Total)",
            "Bettingen Gemeindehaus",
            "Bettingen briefl. & elektr. Stimmende (Total)",
            "Persönlich an der Urne Stimmende AS",
            "Brieflich Stimmende AS",
            "Elektronisch Stimmende AS",
        ]

        dat_sheets = []
        for sheet_name in dat_sheet_names:
            print(f"Reading Abstimmungstitel from {sheet_name}...")
            df_title = pd.read_excel(import_file_name, sheet_name=sheet_name, skiprows=4, index_col=None)
            abst_title_raw = df_title.columns[1]
            # Get String that starts form ')' plus space + 1 characters to the right
            abst_title = abst_title_raw[abst_title_raw.find(")") + 2 :]

            print(f"Reading Abstimmungsart and Date from {sheet_name}...")
            df_meta = pd.read_excel(import_file_name, sheet_name=sheet_name, skiprows=2, index_col=None)
            title_string = df_meta.columns[1]
            abst_type = "kantonal" if title_string.startswith("Kantonal") else "national"
            abst_date_raw = title_string[title_string.find("vom ") + 4 :]
            abst_date = dateparser.parse(abst_date_raw).strftime("%Y-%m-%d")

            print(f"Reading data from {sheet_name}...")
            df = pd.read_excel(
                import_file_name, sheet_name=sheet_name, skiprows=6, index_col=None
            )  # , header=[0, 1, 2])
            df.reset_index(inplace=True)
            gegen_col = get_counterproposal_column(df.columns)
            is_gegenvorschlag = has_counterproposal(abst_title, df.columns)
            if is_gegenvorschlag and gegen_col is None:
                print(f"No counter-proposal column found in {sheet_name}; treating this as non-counterproposal case.")
                is_gegenvorschlag = False

            print("Filtering out Wahllokale...")
            if abst_date < "2023-06-18":
                valid_wahllokale = valid_wahllokale
            elif abst_date < "2025-09-01":
                valid_wahllokale = valid_wahllokale_ab_20230618
            else:
                valid_wahllokale = valid_wahllokale_ab_20250901
            df = df[df["Wahllokale"].isin(valid_wahllokale)]

            print("Renaming columns...")
            df.rename(
                columns={
                    "Wahllokale": "Wahllok_name",
                    "Unnamed: 2": "Stimmr_Anz",
                    "eingelegte": "Eingel_Anz",
                    "leere": "Leer_Anz",
                    "ungültige": "Unguelt_Anz",
                    "Total gültige": "Guelt_Anz",
                    "Ja": "Ja_Anz",
                    "Nein": "Nein_Anz",
                },
                inplace=True,
            )

            print("Setting cell values retrieved earlier...")
            df["Abst_Titel"] = abst_title
            df["Abst_Art"] = abst_type
            df["Abst_Datum"] = abst_date
            df["Abst_ID"] = sheet_name[sheet_name.find("DAT ") + 4]
            df["abst_typ"] = "Abstimmung ohne Gegenvorschlag / Stichfrage"

            df.Guelt_Anz.replace(0, pd.NA, inplace=True)  # Prevent division by zero errors

            if is_gegenvorschlag:
                print("Adding Gegenvorschlag data...")
                result_type = df_meta.columns[15] if len(df_meta.columns) > 15 else df_meta.columns[-1]
                if abst_type == "national":
                    df.abst_typ = "Initiative mit Gegenentwurf und Stichfrage"
                else:
                    df.abst_typ = "Initiative mit Gegenvorschlag und Stichfrage"
                rename_columns = {
                    "Ja.1": "Gege_Ja_Anz",
                    "Nein.1": "Gege_Nein_Anz",
                    "Initiative": "Sti_Initiative_Anz",
                    "ohne gültige Antwort": "Init_OGA_Anz",
                    "ohne gültige Antwort.1": "Gege_OGA_Anz",
                    "ohne gültige Antwort.2": "Sti_OGA_Anz",
                }
                if gegen_col is not None:
                    rename_columns[gegen_col] = "Sti_Gegenvorschlag_Anz"
                df.rename(columns=rename_columns, inplace=True)

                print("Calculating anteil_ja_stimmen for Gegenvorschlag case...")
                for column in [
                    df.Ja_Anz,
                    df.Nein_Anz,
                    df.Gege_Ja_Anz,
                    df.Gege_Nein_Anz,
                    df.Sti_Initiative_Anz,
                    df.Sti_Gegenvorschlag_Anz,
                ]:
                    column.replace(0, pd.NA, inplace=True)  # Prevent division by zero errors

                df["anteil_ja_stimmen"] = df.Ja_Anz / (df.Ja_Anz + df.Nein_Anz)
                df["gege_anteil_ja_Stimmen"] = df.Gege_Ja_Anz / (df.Gege_Ja_Anz + df.Gege_Nein_Anz)
                df["sti_anteil_init_stimmen"] = df.Sti_Initiative_Anz / (
                    df.Sti_Initiative_Anz + df.Sti_Gegenvorschlag_Anz
                )
                columns_to_keep = columns_to_keep + [
                    "Gege_Ja_Anz",
                    "Gege_Nein_Anz",
                    "Sti_Initiative_Anz",
                    "Sti_Gegenvorschlag_Anz",
                    "gege_anteil_ja_Stimmen",
                    "sti_anteil_init_stimmen",
                    "Init_OGA_Anz",
                    "Gege_OGA_Anz",
                    "Sti_OGA_Anz",
                ]
            else:
                print("Adding data for case that is not with Gegenvorschlag...")
                result_type = df_meta.columns[8] if len(df_meta.columns) > 8 else df_meta.columns[-1]
                print("Calculating anteil_ja_stimmen for case that is not with Gegenvorschlag...")
                df["anteil_ja_stimmen"] = df["Ja_Anz"] / df["Guelt_Anz"]

            apply_vote_consistency_rules(df, is_gegenvorschlag)
            clear_counterproposal_fields_for_non_counterproposal(df, is_gegenvorschlag)
            set_elektronisch_as_to_na_if_all_zero(df)
            df["Result_Art"] = result_type
            dat_sheets.append(df)

        print("Creating one dataframe for all Abstimmungen...")
        all_df = pd.concat(dat_sheets)
        print("Keeping only necessary columns...")
        all_df = all_df.filter(columns_to_keep)

        appended_data.append(all_df)
    print(f"Concatenating data from all import files ({appended_data})...")
    concatenated_df = pd.concat(appended_data)
    print("Calculating Abstimmungs-ID based on all data...")
    nat_df = concatenated_df[concatenated_df["Abst_Art"] == "national"]
    if "national" in nat_df["Abst_Art"].unique():
        max_nat_id = int(nat_df["Abst_ID"].max())
        concatenated_df["Abst_ID"] = np.where(
            concatenated_df["Abst_Art"] == "kantonal",
            max_nat_id + concatenated_df["Abst_ID"].astype("int32"),
            concatenated_df["Abst_ID"],
        )
    print('Creating column "Abst_ID_Titel"...')
    concatenated_df["Abst_ID_Titel"] = concatenated_df["Abst_ID"].astype(str) + ": " + concatenated_df["Abst_Titel"]
    # add Wahllokal_ID
    path_wahllokale = "data/Wahllokale.csv"
    df_wahllokale = pd.read_csv(path_wahllokale, encoding="unicode_escape")
    df_wahllokale.rename(columns={"Wahllok_Name": "Wahllok_name"}, inplace=True)
    concatenated_df = pd.merge(concatenated_df, df_wahllokale, on=["Wahllok_name"], how="inner")
    merged_urnen = []
    concatenated_df = merge_zero_urnen(concatenated_df, merged_urnen)
    privacy_warnings.extend(detect_physical_urne_warnings(concatenated_df))
    concatenated_df["id"] = (
        concatenated_df["Abst_Datum"]
        + "_"
        + concatenated_df["Abst_ID"].astype(str).str.zfill(2)
        + "_"
        + concatenated_df["wahllok_id"].astype(str)
    )
    if return_warnings:
        return abst_date, concatenated_df, privacy_warnings, merged_urnen
    return abst_date, concatenated_df


if __name__ == "__main__":
    print(f"Executing {__file__}...")
    main()
