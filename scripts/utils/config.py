from pathlib import Path
from datetime import datetime
import uuid

BASE_DIR = Path("/opt/airflow")

BRONZE_DIR = BASE_DIR / "bronze"
SILVER_DIR = BASE_DIR / "silver"
GOLD_DIR = BASE_DIR / "gold"
AUDIT_DIR = BASE_DIR / "audit"
METADATA_DIR = BASE_DIR / "metadata"

# ---------- raw sources ----------
TMD_RAW_XML = BRONZE_DIR / "tmd" / "3Hours_tmd.xml"
RID_RAW_JSON = BRONZE_DIR / "rid" / "Dam.json"
GISTDA_RAW_CSV = BRONZE_DIR / "gistda" / "3months_flood.csv"
TMD_API_URL = "http://data.tmd.go.th/api/Weather3Hours/V2/?uid=api&ukey=api12345"
RID_API_URL = "https://app.rid.go.th/reservoir/api/dam/public"

# ---------- bronze ----------
TMD_BRONZE_CSV = BRONZE_DIR / "tmd" / "bronze_tmd.csv"
RID_BRONZE_CSV = BRONZE_DIR / "rid" / "bronze_rid.csv"
GISTDA_BRONZE_CSV = BRONZE_DIR / "gistda" / "bronze_gistda.csv"

# ---------- silver normalized tables ----------
SILVER_DAM = SILVER_DIR / "silver_dam.csv"
SILVER_DAM_DAILY = SILVER_DIR / "silver_dam_daily.csv"

SILVER_STATION = SILVER_DIR / "silver_station.csv"
SILVER_WEATHER_OBS = SILVER_DIR / "silver_weather_obs.csv"

SILVER_LOCATION = SILVER_DIR / "silver_location.csv"
SILVER_FLOOD_EVENT = SILVER_DIR / "silver_flood_event.csv"

# backward-compatible aliases
TMD_SILVER_CSV = SILVER_WEATHER_OBS
RID_SILVER_CSV = SILVER_DAM_DAILY
GISTDA_SILVER_CSV = SILVER_FLOOD_EVENT

REJECTED_RECORDS = SILVER_DIR / "rejected" / "rejected_records.csv"

# ---------- audit ----------
DQ_REPORT = AUDIT_DIR / "reports" / "data_quality_report.csv"
PIPELINE_RUNS = AUDIT_DIR / "pipeline_runs.csv"
FILE_MANIFEST = AUDIT_DIR / "manifests" / "file_manifest.csv"

# ---------- metadata ----------
DATA_DICTIONARY = METADATA_DIR / "data_dictionary.csv"

# ---------- gold warehouse / star schema ----------
GOLD_WAREHOUSE_DIR = GOLD_DIR / "warehouse"

DIM_DATE = GOLD_WAREHOUSE_DIR / "dim_date.csv"
DIM_DAM = GOLD_WAREHOUSE_DIR / "dim_dam.csv"
DIM_STATION = GOLD_WAREHOUSE_DIR / "dim_station.csv"
DIM_LOCATION = GOLD_WAREHOUSE_DIR / "dim_location.csv"

FACT_DAM_DAILY = GOLD_WAREHOUSE_DIR / "fact_dam_daily.csv"
FACT_WEATHER_DAILY = GOLD_WAREHOUSE_DIR / "fact_weather_daily.csv"
FACT_FLOOD_EVENT = GOLD_WAREHOUSE_DIR / "fact_flood_event.csv"

# ---------- gold risk / analytics ----------
GOLD_DETAIL = GOLD_DIR / "detail" / "gold_risk_detail.csv"
FACT_FLOOD_RISK = GOLD_DIR / "detail" / "fact_flood_risk.csv"

GOLD_RISK_SUMMARY = GOLD_DIR / "analytics" / "gold_province_risk_summary.csv"
GOLD_DAM_ALERT = GOLD_DIR / "analytics" / "gold_dam_alert_summary.csv"
GOLD_HOTSPOTS = GOLD_DIR / "analytics" / "gold_flood_hotspots.csv"

PIPELINE_RUN_ID = str(uuid.uuid4())
RUN_TS = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

for p in [
    BRONZE_DIR,
    SILVER_DIR,
    GOLD_DIR,
    GOLD_WAREHOUSE_DIR,
    AUDIT_DIR,
    METADATA_DIR,
    SILVER_DIR / "rejected",
    AUDIT_DIR / "reports",
    AUDIT_DIR / "manifests",
    GOLD_DIR / "detail",
    GOLD_DIR / "analytics",
]:
    p.mkdir(parents=True, exist_ok=True)