"""
Weiterverwendungen (Reuses / Showcases) von data.bs.ch

Rebuilds dataset 100080 ("Weiterverwendungen") with ONE row per reuse instead of
one row per (reuse, dataset) combination. All linked datasets, their themes and
publishing organisations are aggregated into list fields.

Sources:
- ODS Explore API v2.1:  /catalog/assets?where=is_showcase            -> the reuses
- ODS Explore API v2.1:  /catalog/assets?where=asset_type="ods_dataset" -> German dataset metadata
- ODS Portal API v1.0:   /related_assets/sources/{slug}                 -> datasets used by a reuse
- data_orig/100091_reuses-categories.xlsx                               -> reuse_category / creator_category
"""

import logging
import os
import re
from html import unescape

import common
import pandas as pd
from common import ODS_API_KEY
from dotenv import load_dotenv

load_dotenv()

BASE_URL = "https://data.bs.ch"
URL_ASSETS = f"{BASE_URL}/api/explore/v2.1/catalog/assets"
URL_RELATED_SOURCES = f"{BASE_URL}/api/portal/v1.0/related_assets/sources/{{slug}}"
# Same relation types the portal front-end uses for "Datasets used"
RELATION_TYPES = ["use", "sameAs", "private_federation", "odsurl_federation", "join", "provided_join"]

PATH_CATEGORIES = os.path.join("data_orig", "100091_reuses-categories.xlsx")
PATH_EXPORT = os.path.join("data", "weiterverwendungen.csv")
FTP_FOLDER = "opendatabs/weiterverwendungen"
ODS_ID = "100XXX"  # TODO: set the ODS id of the new dataset

LIST_SEP = "; "
PAGE_SIZE = 100  # max. limit of the Explore API


### TODO:
# - work with csv instead of excel???


def _headers() -> dict:
    return {"Authorization": f"apikey {ODS_API_KEY}"} if ODS_API_KEY else {}


def get_assets(where: str) -> list[dict]:
    """Page through the Explore API catalog/assets endpoint."""
    results, offset = [], 0
    while True:
        params = {"where": where, "limit": PAGE_SIZE, "offset": offset, "order_by": "created_at DESC"}
        r = common.requests_get(URL_ASSETS, params=params, headers=_headers())
        r.raise_for_status()
        page = r.json()
        results.extend(page["results"])
        offset += PAGE_SIZE
        if offset >= page["total_count"]:
            break
    logging.info(f"Fetched {len(results)} assets for where={where!r}")
    return results


def get_related_datasets(slug: str) -> list[dict]:
    """Return the dataset assets a reuse is based on (their slug is the dataset id, e.g. '100021')."""
    url = URL_RELATED_SOURCES.format(slug=slug)
    params = {"relation_type": RELATION_TYPES, "limit": PAGE_SIZE, "offset": 0}
    assets = []
    while url:
        r = common.requests_get(url, params=params, headers=_headers())
        r.raise_for_status()
        page = r.json()
        # Reuses without linked datasets return {"total_count": 0, "assets": []} instead of "results"
        assets.extend(
            res["asset"]
            for res in page.get("results", [])
            if res["asset"].get("asset_type") == "ods_dataset" and res["asset"].get("visibility") == "domain"
        )
        url, params = page.get("next"), None  # "next" already contains all query params
    return list({a["slug"]: a for a in assets}.values())  # dedupe, keep order


def clean_html(text: str | None) -> str | None:
    """Strip HTML tags (e.g. the ODS 'crosslink' boilerplate of visualisation pages)."""
    if not text:
        return None
    text = re.sub(r"<br\s*/?>|</p>", "\n", text)
    text = unescape(re.sub(r"<[^>]+>", "", text)).strip()
    return text or None


def join_unique(values) -> str | None:
    flat = [v for v in values if v]
    return LIST_SEP.join(dict.fromkeys(flat)) or None


def absolute_url(link: str | None) -> str | None:
    if link and link.startswith("/"):
        return BASE_URL + link
    return link


def load_categories() -> pd.DataFrame:
    """One row per title with reuse_category and creator_category (consistent per title in the Excel)."""
    df = pd.read_excel(PATH_CATEGORIES)
    df["title"] = df["title"].str.strip()
    return df.groupby("title", as_index=False)[["reuse_category", "creator_category"]].first()


def build_reuses(showcases: list[dict], datasets: dict[str, dict], related: dict[str, list[dict]]) -> pd.DataFrame:
    rows = []
    for a in showcases:
        ds_related = related.get(a["slug"], [])
        ds_ids = [d["slug"] for d in ds_related]
        # Prefer the German catalog metadata; fall back to what the related-assets endpoint returned
        ds_meta = [datasets.get(d["slug"], d) for d in ds_related]
        rows.append(
            {
                "titel": a.get("title_de") or a["title"],
                "beschreibung": clean_html(a.get("description_de") or a.get("description")),
                "url": absolute_url(a.get("content_link")),
                "erstellt_am": pd.to_datetime(a["created_at"]).tz_convert("Europe/Zurich").date(),
                "aktualisiert_am": pd.to_datetime(a["updated_at"]).tz_convert("Europe/Zurich").date(),
                "entwickler": a.get("creator_de") or a.get("creator"),
                "kategorie_portal": a.get("category_de") or a.get("category"),
                # API returns {"filename", "mimetype", "url"} – keep only the URL
                "thumbnail": (a.get("thumbnail") or {}).get("url"),
                "anzahl_datensaetze": len(ds_ids),
                "datensatz_ids": join_unique(ds_ids),
                "titel_datensaetze": join_unique(m.get("title_de") or m.get("title") for m in ds_meta),
                "links_datensaetze": join_unique(f"{BASE_URL}/explore/dataset/{i}/" for i in ds_ids),
                # union of all themes of the datasets used, plus the reuse's own themes (cp_ pages have some)
                "themen": join_unique(
                    [t for m in ds_meta for t in (m.get("themes_de") or [])] + (a.get("themes_de") or [])
                ),
                "publizierende_organisationen": join_unique(m.get("creator_de") or m.get("creator") for m in ds_meta),
                "id": a["uid"],
                "link_weiterverwendung": f"{BASE_URL}/explore/assets/{a['slug']}/",
            }
        )
    return pd.DataFrame(rows)


def add_categories(df: pd.DataFrame, df_cat: pd.DataFrame) -> pd.DataFrame:
    df = df.merge(df_cat, how="left", left_on=df["titel"].str.strip(), right_on="title").drop(
        columns=["key_0", "title"], errors="ignore"
    )
    # Visualisation pages created on the portal itself (uid "cp_...") are not in the Excel
    is_portal_page = df["id"].str.startswith("cp_")
    df.loc[is_portal_page, "reuse_category"] = df.loc[is_portal_page, "reuse_category"].fillna("Visualisierung")
    df.loc[is_portal_page, "creator_category"] = df.loc[is_portal_page, "creator_category"].fillna("Öffentliches Organ")
    missing = df.loc[df["reuse_category"].isna(), "titel"].tolist()
    if missing:
        logging.warning(f"{len(missing)} reuses without category in {PATH_CATEGORIES}: {missing}")
    return df.rename(columns={"reuse_category": "art_der_weiterverwendung", "creator_category": "entwickler_kategorie"})


def main():
    # With the API key, restricted assets are returned too – only publish publicly visible reuses
    showcases = get_assets('is_showcase AND visibility="domain"')
    datasets = {d["slug"]: d for d in get_assets('asset_type="ods_dataset" AND visibility="domain"')}
    related = {}
    for a in showcases:
        related[a["slug"]] = get_related_datasets(a["slug"])
        logging.debug(f"{a['slug']}: {len(related[a['slug']])} datasets")

    df = build_reuses(showcases, datasets, related)
    df = add_categories(df, load_categories())

    columns = [
        "titel",
        "beschreibung",
        "url",
        "erstellt_am",
        "aktualisiert_am",
        "art_der_weiterverwendung",
        "entwickler_kategorie",
        "entwickler",
        "kategorie_portal",
        "thumbnail",
        "themen",
        "anzahl_datensaetze",
        "titel_datensaetze",
        "datensatz_ids",
        "links_datensaetze",
        "publizierende_organisationen",
        "id",
        "link_weiterverwendung",
    ]
    df = df[columns].sort_values("erstellt_am", ascending=False)
    logging.info(f"Exporting {len(df)} reuses to {PATH_EXPORT}")
    df.to_csv(PATH_EXPORT, index=False)
    # common.update_ftp_and_odsp(PATH_EXPORT, FTP_FOLDER, ODS_ID)


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    logging.info(f"Executing {__file__}...")
    main()
    logging.info("Job successful.")
