import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests

from scripts.utils.config import RID_API_URL, RID_RAW_JSON, RID_BRONZE_CSV, PIPELINE_RUN_ID
from scripts.utils.helpers import setup_logger, save_csv, record_hash

logger = setup_logger("ingest_rid_api")


def load_existing():
    if Path(RID_BRONZE_CSV).exists():
        return pd.read_csv(RID_BRONZE_CSV)
    return pd.DataFrame()


def fetch_rid_data():
    try:
        logger.info("Calling RID API: %s", RID_API_URL)
        response = requests.get(RID_API_URL, timeout=30)
        response.raise_for_status()
        logger.info("RID API response received")
        return response.json(), "RID_API", "RID_API_public"
    except Exception as e:
        logger.warning("RID API failed, fallback to local file. Error: %s", e)

        with open(RID_RAW_JSON, "r", encoding="utf-8") as f:
            data = json.load(f)

        return data, "RID_FILE", RID_RAW_JSON.name


def normalize_rid_response(data):
    ingested_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    report_date = (
        data.get("date")
        or data.get("report_date")
        or data.get("updated_at")
        or datetime.now().strftime("%Y-%m-%d")
    )

    rows = []

    # Case 1: old/local format
    # {
    #   "date": "...",
    #   "data": [{"region": "...", "dam": [...]}]
    # }
    if isinstance(data, dict) and "data" in data:
        for region_block in data.get("data", []):
            region_name = region_block.get("region")

            for dam in region_block.get("dam", []):
                rows.append({
                    "id": dam.get("id"),
                    "name": dam.get("name"),
                    "owner": dam.get("owner"),
                    "region": region_name,
                    "capacity": dam.get("capacity"),
                    "storage": dam.get("storage"),
                    "active_storage": dam.get("active_storage"),
                    "dead_storage": dam.get("dead_storage"),
                    "volume": dam.get("volume"),
                    "percent_storage": dam.get("percent_storage"),
                    "inflow": dam.get("inflow"),
                    "outflow": dam.get("outflow"),
                    "date": report_date,
                    "ingested_at": ingested_at,
                })

        return pd.DataFrame(rows)

    # Case 2: API returns list directly
    if isinstance(data, list):
        items = data
    elif isinstance(data, dict):
        # try common wrapper keys
        items = (
            data.get("data")
            or data.get("result")
            or data.get("reservoir")
            or data.get("dam")
            or []
        )
    else:
        items = []

    for dam in items:
        rows.append({
            "id": dam.get("id") or dam.get("dam_id") or dam.get("code"),
            "name": dam.get("name") or dam.get("dam_name"),
            "owner": dam.get("owner"),
            "region": dam.get("region"),
            "capacity": dam.get("capacity"),
            "storage": dam.get("storage"),
            "active_storage": dam.get("active_storage"),
            "dead_storage": dam.get("dead_storage"),
            "volume": dam.get("volume"),
            "percent_storage": dam.get("percent_storage"),
            "inflow": dam.get("inflow"),
            "outflow": dam.get("outflow"),
            "date": (
                dam.get("date")
                or dam.get("report_date")
                or dam.get("updated_at")
                or report_date
            ),
            "ingested_at": ingested_at,
        })

    return pd.DataFrame(rows)


def main():
    data, source_system, raw_file_name = fetch_rid_data()

    new_df = normalize_rid_response(data)

    if new_df.empty:
        raise ValueError("RID data is empty after normalization")

    new_df["source_system"] = source_system
    new_df["pipeline_run_id"] = PIPELINE_RUN_ID
    new_df["raw_file_name"] = raw_file_name

    new_df["record_hash"] = new_df.astype(str).apply(
        lambda row: record_hash(row.values),
        axis=1
    )

    existing_df = load_existing()
    combined = pd.concat([existing_df, new_df], ignore_index=True)

    combined = combined.drop_duplicates(subset=["id", "date"], keep="last")
    combined = combined.drop_duplicates(subset=["record_hash"], keep="last")

    save_csv(combined, RID_BRONZE_CSV)

    logger.info("Saved Bronze RID rows: %s", len(combined))
    logger.info("Current RID source: %s", source_system)


if __name__ == "__main__":
    main()