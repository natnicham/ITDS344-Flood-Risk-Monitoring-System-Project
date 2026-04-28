import json
from pathlib import Path
import pandas as pd
from kafka import KafkaConsumer

from scripts.utils.config import TMD_BRONZE_CSV
from scripts.utils.helpers import setup_logger, save_csv, record_hash

logger = setup_logger("tmd_kafka_consumer")

PK_COLS = ["WmoStationNumber", "DateTime"]


def normalize_datetime(series):
    return pd.to_datetime(
        series,
        errors="coerce"
    ).dt.strftime("%Y-%m-%d %H:%M:%S")


def normalize_keys(df):
    if "WmoStationNumber" in df.columns:
        df["WmoStationNumber"] = (
            df["WmoStationNumber"]
            .astype(str)
            .str.strip()
        )

    if "DateTime" in df.columns:
        df["DateTime"] = normalize_datetime(df["DateTime"])

    return df


def load_existing():
    if Path(TMD_BRONZE_CSV).exists():
        df = pd.read_csv(TMD_BRONZE_CSV)
        df = normalize_keys(df)
        return df

    return pd.DataFrame()


def build_hash(df):
    # hash หลัง normalize แล้ว
    df["record_hash"] = df.astype(str).apply(
        lambda row: record_hash(row.values),
        axis=1
    )
    return df


def main():
    consumer = KafkaConsumer(
        "weather_tmd",
        bootstrap_servers="kafka:29092",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="tmd-bronze-consumer-v2",
        consumer_timeout_ms=8000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )

    records = []

    logger.info("Consuming from Kafka topic weather_tmd")

    for msg in consumer:
        records.append(msg.value)

    if not records:
        logger.info("No records consumed from Kafka")
        return

    new_df = pd.DataFrame(records)

    # normalize ก่อน
    new_df = normalize_keys(new_df)

    # hash หลัง normalize
    new_df = build_hash(new_df)

    existing_df = load_existing()

    combined = pd.concat(
        [existing_df, new_df],
        ignore_index=True
    )

    # normalize ซ้ำหลัง concat กัน dirty values
    combined = normalize_keys(combined)

    # drop exact PK duplicates
    before = len(combined)

    combined = combined.drop_duplicates(
        subset=PK_COLS,
        keep="last"
    )

    after_pk = len(combined)

    # rebuild hash after dedup
    combined = build_hash(combined)

    combined = combined.drop_duplicates(
        subset=["record_hash"],
        keep="last"
    )

    after_hash = len(combined)

    save_csv(combined, TMD_BRONZE_CSV)

    logger.info("Rows before dedup: %s", before)
    logger.info("Rows after PK dedup: %s", after_pk)
    logger.info("Rows after hash dedup: %s", after_hash)
    logger.info("Saved Bronze TMD rows: %s", len(combined))


if __name__ == "__main__":
    main()