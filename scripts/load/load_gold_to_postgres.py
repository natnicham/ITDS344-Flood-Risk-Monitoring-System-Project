from pathlib import Path
import pandas as pd
from sqlalchemy import create_engine, text

from scripts.utils.config import (
    DIM_DATE,
    DIM_DAM,
    DIM_STATION,
    DIM_LOCATION,
    FACT_DAM_DAILY,
    FACT_WEATHER_DAILY,
    FACT_FLOOD_EVENT,
    FACT_FLOOD_RISK,
    GOLD_RISK_SUMMARY,
    GOLD_DAM_ALERT,
    GOLD_HOTSPOTS,
)

from scripts.utils.helpers import setup_logger

logger = setup_logger("load_gold_to_postgres")

POSTGRES_URL = "postgresql+psycopg2://flood_user:flood_pass@process-db:5432/flood_dw"


TABLE_MAP = {
    "dim_date": DIM_DATE,
    "dim_dam": DIM_DAM,
    "dim_station": DIM_STATION,
    "dim_location": DIM_LOCATION,
    "fact_dam_daily": FACT_DAM_DAILY,
    "fact_weather_daily": FACT_WEATHER_DAILY,
    "fact_flood_event": FACT_FLOOD_EVENT,
    "fact_flood_risk": FACT_FLOOD_RISK,
    "gold_province_risk_summary": GOLD_RISK_SUMMARY,
    "gold_dam_alert_summary": GOLD_DAM_ALERT,
    "gold_flood_hotspots": GOLD_HOTSPOTS,
}


def load_table(engine, table_name, csv_path):
    if not Path(csv_path).exists():
        logger.warning("Skip %s because file does not exist: %s", table_name, csv_path)
        return

    df = pd.read_csv(csv_path)

    df.to_sql(
        table_name,
        engine,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=1000,
    )

    logger.info("Loaded table %s rows: %s", table_name, len(df))


def main():
    engine = create_engine(POSTGRES_URL)

    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
        logger.info("Connected to PostgreSQL Process DB")

    for table_name, csv_path in TABLE_MAP.items():
        load_table(engine, table_name, csv_path)

    logger.info("Gold tables loaded to PostgreSQL Process DB successfully")


if __name__ == "__main__":
    main()