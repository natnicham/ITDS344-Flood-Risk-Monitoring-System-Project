import re
import unicodedata
import pandas as pd
from pathlib import Path

from scripts.utils.config import *
from scripts.utils.helpers import save_csv, append_csv, setup_logger
from scripts.quality.rules import validate_rainfall, validate_percent_storage

logger = setup_logger("bronze_to_silver_star_v2")


# =========================================================
# Common Cleaning Utilities
# =========================================================

def clean_place(value):
    """
    Standardize Thai location names by removing administrative prefixes
    and normalizing whitespace/unicode.
    Example:
    - จังหวัดเชียงใหม่ -> เชียงใหม่
    - อ.เมือง -> เมือง
    - ต.บางรัก -> บางรัก
    """
    if pd.isna(value):
        return value

    text = unicodedata.normalize("NFKC", str(value))

    remove_tokens = [
        "จังหวัด", "จ.",
        "อำเภอ", "อ.",
        "ตำบล", "ต.",
    ]

    for token in remove_tokens:
        text = text.replace(token, "")

    text = re.sub(r"\s+", " ", text).strip()
    return text


def dq_report_row(source, table_name, total, valid, warning, invalid):
    return {
        "pipeline_run_id": PIPELINE_RUN_ID,
        "source_system": source,
        "table_name": table_name,
        "total_records": total,
        "valid_records": valid,
        "warning_records": warning,
        "invalid_records": invalid,
        "processed_at": RUN_TS,
    }


def save_dq_report(rows):
    df = pd.DataFrame(rows)

    if Path(DQ_REPORT).exists():
        old = pd.read_csv(DQ_REPORT)
        df = pd.concat([old, df], ignore_index=True)

    save_csv(df, DQ_REPORT)


def add_rejected_metadata(df, source_system, table_name, reason):
    rejected = df.copy()
    rejected["source_system_rejected"] = source_system
    rejected["table_name_rejected"] = table_name
    rejected["reject_reason"] = reason
    rejected["rejected_at"] = RUN_TS
    return rejected


# =========================================================
# RID -> silver_dam + silver_dam_daily
# =========================================================

def process_rid():
    df = pd.read_csv(RID_BRONZE_CSV)

    numeric_cols = [
        "capacity",
        "storage",
        "active_storage",
        "dead_storage",
        "volume",
        "percent_storage",
        "inflow",
        "outflow",
    ]

    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date.astype(str)

    # ---------- DQ ----------
    df["dq_percent_storage"] = df["percent_storage"].apply(validate_percent_storage)
    df["dq_missing_inflow"] = df["inflow"].isna()
    df["dq_missing_outflow"] = df["outflow"].isna()

    invalid = df[df["dq_percent_storage"] == "invalid"].copy()

    if len(invalid) > 0:
        append_csv(
            add_rejected_metadata(
                invalid,
                "RID",
                "silver_dam_daily",
                "percent_storage is outside 0-100",
            ),
            REJECTED_RECORDS,
        )

    valid_df = df[df["dq_percent_storage"] != "invalid"].copy()

    valid_df["inflow"] = valid_df["inflow"].fillna(0)
    valid_df["outflow"] = valid_df["outflow"].fillna(0)

    silver_dam = valid_df[
        [
            "id",
            "name",
            "region",
            "owner",
            "capacity",
            "dead_storage",
        ]
    ].drop_duplicates(subset=["id"])

    silver_dam = silver_dam.rename(
        columns={
            "id": "dam_id",
            "name": "dam_name",
            "owner": "dam_owner",
            "capacity": "dam_capacity",
            "dead_storage": "dam_dead_storage",
        }
    )

    silver_dam["created_at"] = RUN_TS
    silver_dam["source_system"] = "RID"
    silver_dam["pipeline_run_id"] = PIPELINE_RUN_ID

    silver_dam_daily = valid_df[
        [
            "id",
            "date",
            "storage",
            "active_storage",
            "volume",
            "percent_storage",
            "inflow",
            "outflow",
            "ingested_at",
            "pipeline_run_id",
            "source_system",
            "record_hash",
        ]
    ].copy()

    silver_dam_daily = silver_dam_daily.rename(
        columns={
            "id": "dam_id",
            "ingested_at": "ingest_timestamp",
        }
    )

    silver_dam_daily = silver_dam_daily.drop_duplicates(
        subset=["dam_id", "date"],
        keep="last",
    )

    silver_dam_daily["processed_at"] = RUN_TS
    silver_dam_daily["data_quality_status"] = "valid"

    save_csv(silver_dam, SILVER_DAM)
    save_csv(silver_dam_daily, SILVER_DAM_DAILY)

    logger.info("silver_dam rows: %s", len(silver_dam))
    logger.info("silver_dam_daily rows: %s", len(silver_dam_daily))

    return [
        dq_report_row(
            "RID",
            "silver_dam",
            len(silver_dam),
            len(silver_dam),
            0,
            0,
        ),
        dq_report_row(
            "RID",
            "silver_dam_daily",
            len(valid_df) + len(invalid),
            len(valid_df[valid_df["dq_percent_storage"] == "valid"]),
            len(valid_df[valid_df["dq_percent_storage"] == "warning"]),
            len(invalid),
        ),
    ]


# =========================================================
# TMD -> silver_station + silver_weather_obs
# =========================================================

def process_tmd():
    df = pd.read_csv(TMD_BRONZE_CSV)

    numeric_cols = [
        "Latitude",
        "Longitude",
        "StationPressure",
        "MeanSeaLevelPressure",
        "AirTemperature",
        "DewPoint",
        "RelativeHumidity",
        "VaporPressure",
        "LandVisibility",
        "WindSpeed",
        "Rainfall",
        "Rainfall24Hr",
    ]

    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    df["DateTime"] = pd.to_datetime(df["DateTime"], errors="coerce")

    # Clean province names for cross-source consistency
    if "Province" in df.columns:
        df["Province"] = df["Province"].apply(clean_place)

    # ---------- DQ ----------
    df["dq_rainfall"] = df["Rainfall"].apply(validate_rainfall)
    df["dq_datetime_missing"] = df["DateTime"].isna()
    df["dq_station_missing"] = df["WmoStationNumber"].isna()
    df["dq_latlon_missing"] = df["Latitude"].isna() | df["Longitude"].isna()

    invalid = df[
        (df["dq_rainfall"] == "invalid")
        | (df["dq_datetime_missing"])
        | (df["dq_station_missing"])
    ].copy()

    if len(invalid) > 0:
        append_csv(
            add_rejected_metadata(
                invalid,
                "TMD",
                "silver_weather_obs",
                "invalid rainfall or missing station/datetime",
            ),
            REJECTED_RECORDS,
        )

    valid_df = df.drop(index=invalid.index).copy()

    silver_station = valid_df[
        [
            "WmoStationNumber",
            "StationNameThai",
            "StationNameEnglish",
            "Province",
            "Latitude",
            "Longitude",
        ]
    ].drop_duplicates(subset=["WmoStationNumber"])

    silver_station = silver_station.reset_index(drop=True)
    silver_station.insert(0, "station_id", range(1, len(silver_station) + 1))

    silver_station = silver_station.rename(
        columns={
            "WmoStationNumber": "wmo_station_number",
            "StationNameThai": "station_name_thai",
            "StationNameEnglish": "station_name_english",
            "Province": "province",
            "Latitude": "latitude",
            "Longitude": "longitude",
        }
    )

    silver_station["created_at"] = RUN_TS
    silver_station["source_system"] = "TMD"
    silver_station["pipeline_run_id"] = PIPELINE_RUN_ID

    station_map = silver_station[
        ["station_id", "wmo_station_number"]
    ]

    valid_df = valid_df.merge(
        station_map,
        left_on="WmoStationNumber",
        right_on="wmo_station_number",
        how="left",
    )

    silver_weather_obs = valid_df[
        [
            "station_id",
            "DateTime",
            "StationPressure",
            "MeanSeaLevelPressure",
            "AirTemperature",
            "DewPoint",
            "RelativeHumidity",
            "VaporPressure",
            "LandVisibility",
            "WindDirection",
            "WindSpeed",
            "Rainfall",
            "Rainfall24Hr",
            "ingested_at",
            "pipeline_run_id",
            "source_system",
            "record_hash",
        ]
    ].copy()

    silver_weather_obs = silver_weather_obs.rename(
        columns={
            "DateTime": "date_time",
            "StationPressure": "station_pressure",
            "MeanSeaLevelPressure": "mean_sea_level_pressure",
            "AirTemperature": "air_temperature",
            "DewPoint": "dew_point",
            "RelativeHumidity": "relative_humidity",
            "VaporPressure": "vapor_pressure",
            "LandVisibility": "land_visibility",
            "WindDirection": "wind_direction",
            "WindSpeed": "wind_speed",
            "Rainfall": "rainfall",
            "Rainfall24Hr": "rainfall_24hr",
            "ingested_at": "ingest_timestamp",
        }
    )

    silver_weather_obs = silver_weather_obs.drop_duplicates(
        subset=["station_id", "date_time"],
        keep="last",
    )

    silver_weather_obs = silver_weather_obs.reset_index(drop=True)
    silver_weather_obs.insert(0, "obs_id", range(1, len(silver_weather_obs) + 1))

    silver_weather_obs["processed_at"] = RUN_TS
    silver_weather_obs["data_quality_status"] = "valid"

    save_csv(silver_station, SILVER_STATION)
    save_csv(silver_weather_obs, SILVER_WEATHER_OBS)

    logger.info("silver_station rows: %s", len(silver_station))
    logger.info("silver_weather_obs rows: %s", len(silver_weather_obs))

    return [
        dq_report_row(
            "TMD",
            "silver_station",
            len(silver_station),
            len(silver_station),
            0,
            0,
        ),
        dq_report_row(
            "TMD",
            "silver_weather_obs",
            len(valid_df) + len(invalid),
            len(valid_df[valid_df["dq_rainfall"] == "valid"]),
            len(valid_df[valid_df["dq_rainfall"] == "warning"]),
            len(invalid),
        ),
    ]


# =========================================================
# GISTDA -> silver_location + silver_flood_event
# =========================================================

def process_gistda():
    df = pd.read_csv(GISTDA_BRONZE_CSV)

    numeric_cols = [
        "F_AREA",
        "flood_area",
        "house",
        "lat",
        "long",
        "SUM_pop",
        "SUM_Buildi",
        "SUM_Hospit",
        "SUM_School",
        "SUM_Dis_km",
        "SUM_Rice_R",
    ]

    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    df["event_day_date"] = pd.to_datetime(
        df["event_year"].astype(str)
        + "-"
        + df["event_month"].astype(str).str.zfill(2)
        + "-"
        + df["event_day"].astype(str).str.zfill(2),
        errors="coerce",
    ).dt.date.astype(str)

    # ---------- DQ ----------
    df["dq_location_missing"] = df["TB_IDN"].isna()
    df["dq_event_date_missing"] = df["event_day_date"].isna()
    df["dq_flood_area_invalid"] = df["flood_area"].fillna(0) < 0

    invalid = df[
        df["dq_location_missing"]
        | df["dq_event_date_missing"]
        | df["dq_flood_area_invalid"]
    ].copy()

    if len(invalid) > 0:
        append_csv(
            add_rejected_metadata(
                invalid,
                "GISTDA",
                "silver_flood_event",
                "missing location/date or negative flood area",
            ),
            REJECTED_RECORDS,
        )

    valid_df = df.drop(index=invalid.index).copy()

    # Clean Thai administrative prefixes before creating location master
    for col in ["TB_TN", "AP_TN", "PV_TN", "RE_NESDB", "RE_ROYIN"]:
        if col in valid_df.columns:
            valid_df[col] = valid_df[col].apply(clean_place)

    silver_location = valid_df[
        [
            "TB_IDN",
            "TB_TN",
            "AP_IDN",
            "AP_TN",
            "PV_IDN",
            "PV_TN",
            "RE_NESDB",
            "RE_ROYIN",
            "lat",
            "long",
        ]
    ].drop_duplicates(subset=["TB_IDN"])

    silver_location = silver_location.reset_index(drop=True)
    silver_location.insert(0, "location_id", range(1, len(silver_location) + 1))

    silver_location = silver_location.rename(
        columns={
            "TB_IDN": "tb_idn",
            "TB_TN": "tb_tn",
            "AP_IDN": "ap_idn",
            "AP_TN": "ap_tn",
            "PV_IDN": "pv_idn",
            "PV_TN": "pv_tn",
            "RE_NESDB": "re_nesdb",
            "RE_ROYIN": "re_royin",
        }
    )

    silver_location["created_at"] = RUN_TS
    silver_location["source_system"] = "GISTDA"
    silver_location["pipeline_run_id"] = PIPELINE_RUN_ID

    location_map = silver_location[
        ["location_id", "tb_idn"]
    ]

    valid_df = valid_df.merge(
        location_map,
        left_on="TB_IDN",
        right_on="tb_idn",
        how="left",
    )

    silver_flood_event = valid_df[
        [
            "location_id",
            "event_day_date",
            "F_AREA",
            "flood_area",
            "house",
            "SUM_pop",
            "SUM_Buildi",
            "SUM_Hospit",
            "SUM_School",
            "SUM_Dis_km",
            "SUM_Rice_R",
            "ingested_at",
            "pipeline_run_id",
            "source_system",
            "record_hash",
        ]
    ].copy()

    silver_flood_event = silver_flood_event.rename(
        columns={
            "event_day_date": "event_day",
            "F_AREA": "f_area",
            "SUM_pop": "sum_pop",
            "SUM_Buildi": "sum_buildi",
            "SUM_Hospit": "sum_hospit",
            "SUM_School": "sum_school",
            "SUM_Dis_km": "sum_dis_km",
            "SUM_Rice_R": "sum_rice_r",
            "ingested_at": "ingest_timestamp",
        }
    )

    silver_flood_event = silver_flood_event.drop_duplicates(
        subset=["location_id", "event_day"],
        keep="last",
    )

    silver_flood_event = silver_flood_event.reset_index(drop=True)
    silver_flood_event.insert(0, "event_id", range(1, len(silver_flood_event) + 1))

    silver_flood_event["processed_at"] = RUN_TS
    silver_flood_event["data_quality_status"] = "valid"

    save_csv(silver_location, SILVER_LOCATION)
    save_csv(silver_flood_event, SILVER_FLOOD_EVENT)

    logger.info("silver_location rows: %s", len(silver_location))
    logger.info("silver_flood_event rows: %s", len(silver_flood_event))

    return [
        dq_report_row(
            "GISTDA",
            "silver_location",
            len(silver_location),
            len(silver_location),
            0,
            0,
        ),
        dq_report_row(
            "GISTDA",
            "silver_flood_event",
            len(valid_df) + len(invalid),
            len(valid_df),
            0,
            len(invalid),
        ),
    ]


def main():
    reports = []

    for part in process_rid():
        reports.append(part)

    for part in process_tmd():
        reports.append(part)

    for part in process_gistda():
        reports.append(part)

    save_dq_report(reports)

    logger.info("Bronze to Silver normalized model completed")
    logger.info("DQ report generated")


if __name__ == "__main__":
    main()