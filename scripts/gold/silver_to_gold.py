from pathlib import Path
import re
import unicodedata
import pandas as pd

from scripts.utils.config import (
    SILVER_DAM,
    SILVER_DAM_DAILY,
    SILVER_STATION,
    SILVER_WEATHER_OBS,
    SILVER_LOCATION,
    SILVER_FLOOD_EVENT,
    DIM_DATE,
    DIM_DAM,
    DIM_STATION,
    DIM_LOCATION,
    FACT_DAM_DAILY,
    FACT_WEATHER_DAILY,
    FACT_FLOOD_EVENT,
    FACT_FLOOD_RISK,
    GOLD_DETAIL,
    GOLD_RISK_SUMMARY,
    GOLD_DAM_ALERT,
    GOLD_HOTSPOTS,
    PIPELINE_RUN_ID,
    RUN_TS,
)

from scripts.utils.helpers import save_csv, setup_logger
from scripts.quality.rules import flood_risk_score, classify_risk

logger = setup_logger("silver_to_gold_star_v2")

# เพิ่ม dim_region โดยไม่ต้องแก้ config.py
DIM_REGION = Path(DIM_LOCATION).parent / "dim_region.csv"


# =========================================================
# Region Standardization
# =========================================================

REGION_MAP = {
    # North
    "ภาคเหนือ": ("ภาคเหนือ", "North"),
    "เหนือ": ("ภาคเหนือ", "North"),
    "north": ("ภาคเหนือ", "North"),
    "northern": ("ภาคเหนือ", "North"),

    # Northeast
    "ภาคตะวันออกเฉียงเหนือ": ("ภาคตะวันออกเฉียงเหนือ", "Northeast"),
    "ตะวันออกเฉียงเหนือ": ("ภาคตะวันออกเฉียงเหนือ", "Northeast"),
    "ภาคอีสาน": ("ภาคตะวันออกเฉียงเหนือ", "Northeast"),
    "อีสาน": ("ภาคตะวันออกเฉียงเหนือ", "Northeast"),
    "northeast": ("ภาคตะวันออกเฉียงเหนือ", "Northeast"),
    "northeastern": ("ภาคตะวันออกเฉียงเหนือ", "Northeast"),
    "north eastern": ("ภาคตะวันออกเฉียงเหนือ", "Northeast"),

    # Central
    "ภาคกลาง": ("ภาคกลาง", "Central"),
    "กลาง": ("ภาคกลาง", "Central"),
    "central": ("ภาคกลาง", "Central"),

    # East
    "ภาคตะวันออก": ("ภาคตะวันออก", "East"),
    "ตะวันออก": ("ภาคตะวันออก", "East"),
    "east": ("ภาคตะวันออก", "East"),
    "eastern": ("ภาคตะวันออก", "East"),

    # West
    "ภาคตะวันตก": ("ภาคตะวันตก", "West"),
    "ตะวันตก": ("ภาคตะวันตก", "West"),
    "west": ("ภาคตะวันตก", "West"),
    "western": ("ภาคตะวันตก", "West"),

    # South
    "ภาคใต้": ("ภาคใต้", "South"),
    "ใต้": ("ภาคใต้", "South"),
    "south": ("ภาคใต้", "South"),
    "southern": ("ภาคใต้", "South"),

    # Bangkok / special case
    "กรุงเทพมหานคร": ("กรุงเทพมหานคร", "Bangkok Metropolitan"),
    "กรุงเทพ": ("กรุงเทพมหานคร", "Bangkok Metropolitan"),
    "bangkok": ("กรุงเทพมหานคร", "Bangkok Metropolitan"),
    "bangkok metropolitan": ("กรุงเทพมหานคร", "Bangkok Metropolitan"),
}


def normalize_text(value):
    if pd.isna(value):
        return None

    text = unicodedata.normalize("NFKC", str(value))
    text = re.sub(r"\s+", " ", text).strip()
    return text


def standardize_region(value):
    """
    Convert Thai/English region labels into consistent canonical values.

    Returns:
        region_name_th, region_name_en
    """
    text = normalize_text(value)

    if not text:
        return "ไม่ระบุ", "Unknown"

    key = text.lower().strip()
    key = key.replace(".", "")
    key = re.sub(r"\s+", " ", key)

    # Direct match
    if key in REGION_MAP:
        return REGION_MAP[key]

    # Partial match fallback
    for pattern, mapped in REGION_MAP.items():
        if pattern in key:
            return mapped

    # If unknown, keep original text but mark English as Unknown
    return text, "Unknown"


def build_dim_region(*region_sources):
    """
    Build a shared region dimension from dim_dam and dim_location region fields.
    """
    rows = []

    for source in region_sources:
        if source is None:
            continue

        for value in source.dropna().unique():
            th, en = standardize_region(value)
            rows.append(
                {
                    "region_name_th": th,
                    "region_name_en": en,
                }
            )

    dim_region = pd.DataFrame(rows)

    if dim_region.empty:
        dim_region = pd.DataFrame(
            [
                {
                    "region_name_th": "ไม่ระบุ",
                    "region_name_en": "Unknown",
                }
            ]
        )

    dim_region = (
        dim_region
        .drop_duplicates(subset=["region_name_th", "region_name_en"])
        .sort_values("region_name_th")
        .reset_index(drop=True)
    )

    dim_region.insert(0, "region_id", range(1, len(dim_region) + 1))
    dim_region["created_at"] = RUN_TS
    dim_region["pipeline_run_id"] = PIPELINE_RUN_ID

    return dim_region


def attach_region_id(df, source_col, dim_region):
    """
    Add region_id, standardized Thai region, and standardized English region.
    """
    result = df.copy()

    if source_col not in result.columns:
        result["region_name_th"] = "ไม่ระบุ"
        result["region_name_en"] = "Unknown"
    else:
        standardized = result[source_col].apply(standardize_region)
        result["region_name_th"] = standardized.apply(lambda x: x[0])
        result["region_name_en"] = standardized.apply(lambda x: x[1])

    result = result.merge(
        dim_region[["region_id", "region_name_th", "region_name_en"]],
        on=["region_name_th", "region_name_en"],
        how="left",
    )

    return result


def build_dim_date(weather, dam_daily, flood_event):
    weather_dates = pd.to_datetime(weather["date_time"], errors="coerce").dt.date.astype(str)
    dam_dates = pd.to_datetime(dam_daily["date"], errors="coerce").dt.date.astype(str)
    flood_dates = pd.to_datetime(flood_event["event_day"], errors="coerce").dt.date.astype(str)

    dates = pd.concat(
        [
            pd.Series(weather_dates),
            pd.Series(dam_dates),
            pd.Series(flood_dates),
        ],
        ignore_index=True,
    )

    dim_date = pd.DataFrame({"full_date": dates})
    dim_date = dim_date.dropna()
    dim_date = dim_date[dim_date["full_date"] != "NaT"]
    dim_date = dim_date.drop_duplicates().sort_values("full_date").reset_index(drop=True)

    dim_date.insert(0, "date_id", range(1, len(dim_date) + 1))

    parsed = pd.to_datetime(dim_date["full_date"], errors="coerce")
    dim_date["year"] = parsed.dt.year
    dim_date["month"] = parsed.dt.month
    dim_date["day"] = parsed.dt.day
    dim_date["quarter"] = parsed.dt.quarter
    dim_date["created_at"] = RUN_TS
    dim_date["pipeline_run_id"] = PIPELINE_RUN_ID

    return dim_date


def main():
    # -----------------------------
    # Read Silver normalized tables
    # -----------------------------
    dam = pd.read_csv(SILVER_DAM)
    dam_daily = pd.read_csv(SILVER_DAM_DAILY)
    station = pd.read_csv(SILVER_STATION)
    weather = pd.read_csv(SILVER_WEATHER_OBS)
    location = pd.read_csv(SILVER_LOCATION)
    flood_event = pd.read_csv(SILVER_FLOOD_EVENT)

    # -----------------------------
    # Shared Region Dimension
    # -----------------------------
    # RID dam region is usually Thai.
    # GISTDA location region can contain Thai/English fields.
    location_region_source = None

    if "re_nesdb" in location.columns:
        location_region_source = location["re_nesdb"]
    elif "re_royin" in location.columns:
        location_region_source = location["re_royin"]

    dam_region_source = dam["region"] if "region" in dam.columns else None

    dim_region = build_dim_region(dam_region_source, location_region_source)
    save_csv(dim_region, DIM_REGION)
    logger.info("dim_region rows: %s", len(dim_region))

    # -----------------------------
    # Dimension Tables
    # -----------------------------
    dim_dam = dam.copy()
    dim_dam = attach_region_id(dim_dam, "region", dim_region)

    dim_dam["created_at"] = RUN_TS
    dim_dam["pipeline_run_id"] = PIPELINE_RUN_ID

    dim_station = station.copy()
    dim_station["created_at"] = RUN_TS
    dim_station["pipeline_run_id"] = PIPELINE_RUN_ID

    dim_location = location.copy()

    if "re_nesdb" in dim_location.columns:
        dim_location = attach_region_id(dim_location, "re_nesdb", dim_region)
    elif "re_royin" in dim_location.columns:
        dim_location = attach_region_id(dim_location, "re_royin", dim_region)
    else:
        dim_location = attach_region_id(dim_location, None, dim_region)

    dim_location["created_at"] = RUN_TS
    dim_location["pipeline_run_id"] = PIPELINE_RUN_ID

    dim_date = build_dim_date(weather, dam_daily, flood_event)

    save_csv(dim_dam, DIM_DAM)
    save_csv(dim_station, DIM_STATION)
    save_csv(dim_location, DIM_LOCATION)
    save_csv(dim_date, DIM_DATE)

    logger.info("dim_dam rows: %s", len(dim_dam))
    logger.info("dim_station rows: %s", len(dim_station))
    logger.info("dim_location rows: %s", len(dim_location))
    logger.info("dim_date rows: %s", len(dim_date))

    # -----------------------------
    # Date mapping
    # -----------------------------
    date_map = dim_date[["date_id", "full_date"]]

    # -----------------------------
    # Fact: Dam Daily
    # -----------------------------
    fact_dam = dam_daily.copy()
    fact_dam["full_date"] = pd.to_datetime(fact_dam["date"], errors="coerce").dt.date.astype(str)

    fact_dam = fact_dam.merge(date_map, on="full_date", how="left")

    fact_dam = fact_dam[
        [
            "dam_id",
            "date_id",
            "date",
            "storage",
            "active_storage",
            "volume",
            "percent_storage",
            "inflow",
            "outflow",
            "data_quality_status",
            "pipeline_run_id",
            "processed_at",
        ]
    ]

    fact_dam.insert(0, "fact_dam_id", range(1, len(fact_dam) + 1))
    save_csv(fact_dam, FACT_DAM_DAILY)
    logger.info("fact_dam_daily rows: %s", len(fact_dam))

    # -----------------------------
    # Fact: Weather Daily
    # -----------------------------
    weather["date_time"] = pd.to_datetime(weather["date_time"], errors="coerce")
    weather["full_date"] = weather["date_time"].dt.date.astype(str)

    fact_weather = (
        weather.groupby(["station_id", "full_date"], as_index=False)
        .agg(
            avg_air_temperature=("air_temperature", "mean"),
            avg_relative_humidity=("relative_humidity", "mean"),
            max_rainfall_24hr=("rainfall_24hr", "max"),
            total_rainfall=("rainfall", "sum"),
            weather_obs_count=("obs_id", "count"),
        )
    )

    fact_weather = fact_weather.merge(date_map, on="full_date", how="left")
    fact_weather.insert(0, "fact_weather_id", range(1, len(fact_weather) + 1))
    fact_weather["pipeline_run_id"] = PIPELINE_RUN_ID
    fact_weather["processed_at"] = RUN_TS

    fact_weather = fact_weather[
        [
            "fact_weather_id",
            "station_id",
            "date_id",
            "full_date",
            "avg_air_temperature",
            "avg_relative_humidity",
            "max_rainfall_24hr",
            "total_rainfall",
            "weather_obs_count",
            "pipeline_run_id",
            "processed_at",
        ]
    ]

    save_csv(fact_weather, FACT_WEATHER_DAILY)
    logger.info("fact_weather_daily rows: %s", len(fact_weather))

    # -----------------------------
    # Fact: Flood Event
    # -----------------------------
    fact_flood = flood_event.copy()
    fact_flood["full_date"] = pd.to_datetime(fact_flood["event_day"], errors="coerce").dt.date.astype(str)
    fact_flood = fact_flood.merge(date_map, on="full_date", how="left")

    fact_flood = fact_flood[
        [
            "event_id",
            "location_id",
            "date_id",
            "event_day",
            "f_area",
            "flood_area",
            "house",
            "sum_pop",
            "sum_buildi",
            "sum_hospit",
            "sum_school",
            "sum_dis_km",
            "sum_rice_r",
            "data_quality_status",
            "pipeline_run_id",
            "processed_at",
        ]
    ]

    fact_flood = fact_flood.rename(columns={"event_id": "fact_flood_event_id"})
    save_csv(fact_flood, FACT_FLOOD_EVENT)
    logger.info("fact_flood_event rows: %s", len(fact_flood))

    # -----------------------------
    # Fact: Flood Risk
    # province-level derived fact
    # -----------------------------
    station_province = dim_station[["station_id", "province"]]

    weather_risk = fact_weather.merge(
        station_province,
        on="station_id",
        how="left",
    )

    province_weather = (
        weather_risk.groupby(["province", "full_date"], as_index=False)
        .agg(
            max_rainfall_24hr=("max_rainfall_24hr", "max"),
            avg_rainfall_24hr=("max_rainfall_24hr", "mean"),
            weather_station_count=("station_id", "nunique"),
        )
    )

    dam_risk = (
        fact_dam.groupby("date", as_index=False)
        .agg(
            max_dam_storage=("percent_storage", "max"),
            avg_dam_storage=("percent_storage", "mean"),
            dam_count=("dam_id", "nunique"),
            high_storage_dam_count=("percent_storage", lambda x: (x >= 80).sum()),
        )
        .rename(columns={"date": "full_date"})
    )

    location_province = dim_location[["location_id", "pv_tn"]]

    flood_risk = fact_flood.merge(
        location_province,
        on="location_id",
        how="left",
    )

    province_flood = (
        flood_risk.groupby(["pv_tn", "event_day"], as_index=False)
        .agg(
            total_flood_area=("flood_area", "sum"),
            flood_event_count=("fact_flood_event_id", "count"),
        )
        .rename(columns={"pv_tn": "province", "event_day": "full_date"})
    )

    risk_detail = province_weather.merge(
        dam_risk,
        on="full_date",
        how="left",
    )

    risk_detail = risk_detail.merge(
        province_flood,
        on=["province", "full_date"],
        how="left",
    )

    risk_detail["max_dam_storage"] = risk_detail["max_dam_storage"].fillna(0)
    risk_detail["avg_dam_storage"] = risk_detail["avg_dam_storage"].fillna(0)
    risk_detail["dam_count"] = risk_detail["dam_count"].fillna(0)
    risk_detail["high_storage_dam_count"] = risk_detail["high_storage_dam_count"].fillna(0)
    risk_detail["total_flood_area"] = risk_detail["total_flood_area"].fillna(0)
    risk_detail["flood_event_count"] = risk_detail["flood_event_count"].fillna(0)

    risk_detail["past_flood_event"] = risk_detail["flood_event_count"] > 0

    risk_detail["risk_score"] = risk_detail.apply(
        lambda row: flood_risk_score(
            row["max_rainfall_24hr"],
            row["max_dam_storage"],
            row["past_flood_event"],
        ),
        axis=1,
    )

    risk_detail["risk_level"] = risk_detail["risk_score"].apply(classify_risk)
    risk_detail["pipeline_run_id"] = PIPELINE_RUN_ID
    risk_detail["processed_at"] = RUN_TS
    risk_detail["source_system"] = "DERIVED_GOLD"

    risk_detail = risk_detail.rename(
        columns={
            "province": "Province",
            "full_date": "risk_date",
        }
    )

    risk_detail.insert(0, "risk_id", range(1, len(risk_detail) + 1))

    save_csv(risk_detail, FACT_FLOOD_RISK)
    save_csv(risk_detail, GOLD_DETAIL)

    logger.info("fact_flood_risk rows: %s", len(risk_detail))

    # -----------------------------
    # Gold Analytics
    # -----------------------------
    province_summary = (
        risk_detail.groupby("Province", as_index=False)
        .agg(
            max_risk_score=("risk_score", "max"),
            avg_risk_score=("risk_score", "mean"),
            critical_days=("risk_level", lambda x: (x == "CRITICAL").sum()),
            high_days=("risk_level", lambda x: (x == "HIGH").sum()),
            total_flood_area=("total_flood_area", "sum"),
            max_rainfall_24hr=("max_rainfall_24hr", "max"),
        )
        .sort_values("max_risk_score", ascending=False)
    )

    save_csv(province_summary, GOLD_RISK_SUMMARY)
    logger.info("gold_province_risk_summary rows: %s", len(province_summary))

    dam_alert = fact_dam.copy()
    dam_alert["dam_alert_level"] = dam_alert["percent_storage"].apply(
        lambda x: "CRITICAL" if x >= 90 else "WARNING" if x >= 80 else "NORMAL"
    )

    dam_alert_summary = (
        dam_alert.groupby(["date", "dam_alert_level"], as_index=False)
        .agg(
            dam_count=("dam_id", "nunique"),
            max_percent_storage=("percent_storage", "max"),
            avg_percent_storage=("percent_storage", "mean"),
        )
        .rename(columns={"date": "risk_date"})
    )

    save_csv(dam_alert_summary, GOLD_DAM_ALERT)
    logger.info("gold_dam_alert_summary rows: %s", len(dam_alert_summary))

    hotspot = (
        fact_flood.merge(
            dim_location[["location_id", "pv_tn", "tb_tn", "region_id"]],
            on="location_id",
            how="left",
        )
        .groupby(["pv_tn", "tb_tn", "region_id"], as_index=False)
        .agg(
            flood_event_count=("fact_flood_event_id", "count"),
            total_flood_area=("flood_area", "sum"),
        )
        .sort_values(["flood_event_count", "total_flood_area"], ascending=False)
        .rename(columns={"pv_tn": "Province", "tb_tn": "location_name"})
    )

    save_csv(hotspot, GOLD_HOTSPOTS)
    logger.info("gold_flood_hotspots rows: %s", len(hotspot))

    logger.info("Silver to Gold Star Schema completed successfully")


if __name__ == "__main__":
    main()