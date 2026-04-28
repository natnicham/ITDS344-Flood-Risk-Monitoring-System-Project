from datetime import datetime
from pathlib import Path
import pandas as pd

from scripts.utils.config import GISTDA_RAW_CSV, GISTDA_BRONZE_CSV, PIPELINE_RUN_ID
from scripts.utils.helpers import setup_logger, save_csv, record_hash

logger = setup_logger("ingest_gistda")


def load_existing():
    if Path(GISTDA_BRONZE_CSV).exists():
        return pd.read_csv(GISTDA_BRONZE_CSV)
    return pd.DataFrame()


def main():
    df = pd.read_csv(GISTDA_RAW_CSV, encoding="utf-8")

    df["source_system"] = "GISTDA"
    df["ingested_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    df["pipeline_run_id"] = PIPELINE_RUN_ID
    df["raw_file_name"] = GISTDA_RAW_CSV.name

    df["record_hash"] = df.astype(str).apply(
        lambda row: record_hash(row.values),
        axis=1
    )

    existing_df = load_existing()
    combined = pd.concat([existing_df, df], ignore_index=True)

    pk_cols = [
        c for c in ["event_year", "event_month", "event_day", "TB_IDN"]
        if c in combined.columns
    ]

    if pk_cols:
        combined = combined.drop_duplicates(subset=pk_cols, keep="last")

    combined = combined.drop_duplicates(subset=["record_hash"], keep="last")

    save_csv(combined, GISTDA_BRONZE_CSV)
    logger.info("Saved Bronze GISTDA rows: %s", len(combined))


if __name__ == "__main__":
    main()