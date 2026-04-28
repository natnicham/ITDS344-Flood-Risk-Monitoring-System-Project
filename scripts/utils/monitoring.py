from pathlib import Path
from datetime import datetime
import pandas as pd

from scripts.utils.config import (
    PIPELINE_RUN_ID,
    TMD_BRONZE_CSV,
    RID_BRONZE_CSV,
    GISTDA_BRONZE_CSV,
    SILVER_DAM,
    SILVER_DAM_DAILY,
    SILVER_STATION,
    SILVER_WEATHER_OBS,
    SILVER_LOCATION,
    SILVER_FLOOD_EVENT,
    REJECTED_RECORDS,
    DQ_REPORT,
    DIM_DATE,
    DIM_DAM,
    DIM_STATION,
    DIM_LOCATION,
    FACT_DAM_DAILY,
    FACT_WEATHER_DAILY,
    FACT_FLOOD_EVENT,
    FACT_FLOOD_RISK,
    AUDIT_DIR,
)

from scripts.utils.helpers import save_csv, setup_logger

logger = setup_logger("pipeline_monitoring")


MONITORING_REPORT = AUDIT_DIR / "reports" / "pipeline_monitoring_report.csv"


def count_rows(path):
    if not Path(path).exists():
        return 0

    try:
        return len(pd.read_csv(path))
    except Exception:
        return 0


def latest_dq_pass_rate():
    if not Path(DQ_REPORT).exists():
        return 0

    df = pd.read_csv(DQ_REPORT)

    if df.empty:
        return 0

    latest_run = df["pipeline_run_id"].iloc[-1]
    latest = df[df["pipeline_run_id"] == latest_run]

    total = latest["total_records"].sum()
    invalid = latest["invalid_records"].sum()

    if total == 0:
        return 0

    return round(((total - invalid) / total) * 100, 2)


def main():
    bronze_tmd_rows = count_rows(TMD_BRONZE_CSV)
    bronze_rid_rows = count_rows(RID_BRONZE_CSV)
    bronze_gistda_rows = count_rows(GISTDA_BRONZE_CSV)

    silver_dam_rows = count_rows(SILVER_DAM)
    silver_dam_daily_rows = count_rows(SILVER_DAM_DAILY)
    silver_station_rows = count_rows(SILVER_STATION)
    silver_weather_rows = count_rows(SILVER_WEATHER_OBS)
    silver_location_rows = count_rows(SILVER_LOCATION)
    silver_flood_rows = count_rows(SILVER_FLOOD_EVENT)

    gold_dim_date_rows = count_rows(DIM_DATE)
    gold_dim_dam_rows = count_rows(DIM_DAM)
    gold_dim_station_rows = count_rows(DIM_STATION)
    gold_dim_location_rows = count_rows(DIM_LOCATION)

    gold_fact_dam_rows = count_rows(FACT_DAM_DAILY)
    gold_fact_weather_rows = count_rows(FACT_WEATHER_DAILY)
    gold_fact_flood_rows = count_rows(FACT_FLOOD_EVENT)
    gold_fact_risk_rows = count_rows(FACT_FLOOD_RISK)

    rejected_rows = count_rows(REJECTED_RECORDS)
    dq_pass_rate = latest_dq_pass_rate()

    report = pd.DataFrame([{
        "pipeline_run_id": PIPELINE_RUN_ID,
        "monitoring_created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),

        "bronze_tmd_rows": bronze_tmd_rows,
        "bronze_rid_rows": bronze_rid_rows,
        "bronze_gistda_rows": bronze_gistda_rows,
        "bronze_total_rows": bronze_tmd_rows + bronze_rid_rows + bronze_gistda_rows,

        "silver_dam_rows": silver_dam_rows,
        "silver_dam_daily_rows": silver_dam_daily_rows,
        "silver_station_rows": silver_station_rows,
        "silver_weather_rows": silver_weather_rows,
        "silver_location_rows": silver_location_rows,
        "silver_flood_rows": silver_flood_rows,
        "silver_total_rows": (
            silver_dam_rows
            + silver_dam_daily_rows
            + silver_station_rows
            + silver_weather_rows
            + silver_location_rows
            + silver_flood_rows
        ),

        "gold_dim_date_rows": gold_dim_date_rows,
        "gold_dim_dam_rows": gold_dim_dam_rows,
        "gold_dim_station_rows": gold_dim_station_rows,
        "gold_dim_location_rows": gold_dim_location_rows,
        "gold_fact_dam_rows": gold_fact_dam_rows,
        "gold_fact_weather_rows": gold_fact_weather_rows,
        "gold_fact_flood_rows": gold_fact_flood_rows,
        "gold_fact_risk_rows": gold_fact_risk_rows,
        "gold_total_rows": (
            gold_dim_date_rows
            + gold_dim_dam_rows
            + gold_dim_station_rows
            + gold_dim_location_rows
            + gold_fact_dam_rows
            + gold_fact_weather_rows
            + gold_fact_flood_rows
            + gold_fact_risk_rows
        ),

        "rejected_records": rejected_rows,
        "dq_pass_rate_percent": dq_pass_rate,
        "monitoring_status": "HEALTHY" if dq_pass_rate >= 95 else "WARNING",
    }])

    save_csv(report, MONITORING_REPORT)

    logger.info("Pipeline monitoring report generated")
    logger.info("DQ pass rate: %s%%", dq_pass_rate)
    logger.info("Rejected records: %s", rejected_rows)


if __name__ == "__main__":
    main()