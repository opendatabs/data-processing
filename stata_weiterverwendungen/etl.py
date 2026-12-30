import json
import logging
import os
import smtplib

import common
import pandas as pd
from common import email_message
from dotenv import load_dotenv

load_dotenv()

URL_ASSETS = "https://data.bs.ch/api/explore/v2.1/catalog/assets"
URL_RELATED_SOURCES = "https://data.bs.ch/api/portal/v1.0/related_assets/sources/{slug}"
LIST_SEP = "; "
PAGE_SIZE = 100  # max. limit of the Explore API


#### TODO:
# - add email for missing entries (uuid and title);
#   use e.g. https://data.bs.ch/api/explore/v2.1/catalog/assets?where=uid=%22ea_53llwz%22 for more information


#################### extract ##########################################################################################

"""
used for api calls: 
- https://data.bs.ch/api/explore/v2.1/catalog/assets?where=is_showcase: list of all showcases/reuses,
    used for Title, description, url, created and updated dates, creator, thumbnail, uid, slug, the reuse's own themes
- https://data.bs.ch/api/explore/v2.1/catalog/assets?where=asset_type=%22ods_dataset%22: all datasets, to get related datasets
    used for german themes
"""


def get_assets(where: str) -> list[dict]:
    """Page through the Explore API catalog/assets endpoint."""
    results, offset = [], 0
    while True:
        params = {"where": where, "limit": PAGE_SIZE, "offset": offset, "order_by": "created_at DESC"}
        r = common.requests_get(URL_ASSETS, params=params)
        page = r.json()
        results.extend(page["results"])
        offset += PAGE_SIZE
        if offset >= page["total_count"]:
            break
    logging.info(f"Fetched {len(results)} assets for where={where!r}")
    return results


"""
used for api calls https://data.bs.ch/api/portal/v1.0/related_assets/sources/{slug}, once per reuse to get the related datasets
"""


def get_related_datasets(slug: str) -> list[dict]:
    url = URL_RELATED_SOURCES.format(slug=slug)
    params = {"limit": PAGE_SIZE, "offset": 0}
    assets = []
    while url:
        r = common.requests_get(url, params=params)
        page = r.json()
        assets.extend(
            res["asset"]
            for res in page.get("results", [])
            if res["asset"].get("asset_type") == "ods_dataset" and res["asset"].get("visibility") == "domain"
        )
        url, params = page.get("next"), None
    return list({a["slug"]: a for a in assets}.values())


"""
read the json file to get uid (for join), reuse_category, creator_category
"""


def load_categories() -> pd.DataFrame:
    with open(os.path.join("data_orig", "100091_reuses-categories.json"), encoding="utf-8") as f:
        entries = json.load(f)
    return pd.DataFrame(entries, columns=["uid", "reuse_category", "creator_category"])


############################### transform #############################################################################


def join_unique(values) -> str | None:
    flat = [v for v in values if v]
    return LIST_SEP.join(dict.fromkeys(flat)) or None


# some links in the resuses are relative like "/pages/visualisation-100215/", some are complete like "https://www.wobillig.ch/basel"
def absolute_url(link: str | None) -> str | None:
    if link and link.startswith("/"):
        return "https://data.bs.ch" + link
    return link


def build_reuses(showcases: list[dict], datasets: dict[str, dict], related: dict[str, list[dict]]) -> pd.DataFrame:
    rows = []
    for a in showcases:
        ds_related = related.get(a["slug"], [])
        ds_ids = [d["slug"] for d in ds_related]
        # Prefer the German catalog metadata; fall back to what the related-assets endpoint returned
        ds_meta = [datasets.get(d["slug"], d) for d in ds_related]
        rows.append(
            {
                "title": a.get("title_de") or a["title"],
                "description": a.get("description_de") or a.get("description"),
                "url": absolute_url(a.get("content_link")),
                "created_at": pd.to_datetime(a["created_at"]).tz_convert("Europe/Zurich").date(),
                "user_full_name": a.get("creator_de") or a.get("creator"),
                "thumbnail": (a.get("thumbnail") or {}).get("url"),
                "dataset_id": join_unique(ds_ids),
                "dataset_title": join_unique(m.get("title_de") or m.get("title") for m in ds_meta),
                "link_zum_datensatz": join_unique(f"https://data.bs.ch/explore/dataset/{i}/" for i in ds_ids),
                # union of all themes of the datasets used, plus the reuse's own themes (cp_ pages have some)
                "themes": join_unique(
                    [t for m in ds_meta for t in (m.get("themes_de") or [])] + (a.get("themes_de") or [])
                ),
                "creator": join_unique(m.get("creator_de") or m.get("creator") for m in ds_meta),
                "id": a["uid"],
                "reuse_link": f"https://data.bs.ch/explore/assets/{a['slug']}/",
            }
        )
    return pd.DataFrame(rows)


""" 
add reuse_category and creator_category
"""


def add_categories(df: pd.DataFrame, df_cat: pd.DataFrame) -> pd.DataFrame:
    df = df.merge(df_cat, how="left", left_on="id", right_on="uid").drop(columns=["uid"])

    # TODO: write an email from this
    missing = df.loc[df["reuse_category"].isna(), ["id", "title"]]
    if not missing.empty:
        logging.warning(f"{len(missing)} reuses without category: {list(missing.itertuples(index=False, name=None))}")
        text = "There are missing reuses in StatA/Weiterverwendungen/100091_reuses-categories.json, please update.\n\n"
        text += f"{len(missing)} reuses without category: {list(missing.itertuples(index=False, name=None))}"
        msg = email_message(subject="Warning Weiterverwendungen", text=text, img=None, attachment=None)
        try:
            common.send_email(msg)
        except (smtplib.SMTPException, OSError) as e:
            logging.error(f"Could not send warning email: {e}")

    return df


def main():
    showcases = get_assets('is_showcase AND visibility="domain"')
    datasets = {d["slug"]: d for d in get_assets('asset_type="ods_dataset" AND visibility="domain"')}
    related = {}
    for a in showcases:
        related[a["slug"]] = get_related_datasets(a["slug"])
        logging.debug(f"{a['slug']}: {len(related[a['slug']])} datasets")

    df = build_reuses(showcases, datasets, related)
    df = add_categories(df, load_categories())

    df.to_csv(os.path.join("data", "weiterverwendungen.csv"), index=False)
    # common.update_ftp_and_odsp(os.path.join("data", "weiterverwendungen.csv"), "weiterverwendungen", "100080")


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    logging.info(f"Executing {__file__}...")
    main()
    logging.info("Job successful.")
