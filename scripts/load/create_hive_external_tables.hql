CREATE DATABASE IF NOT EXISTS flood_dw;
USE flood_dw;

-- DIM TABLES

DROP TABLE IF EXISTS dim_date_ext;

CREATE EXTERNAL TABLE dim_date_ext(
date_id INT,
full_date STRING,
year INT,
month INT,
day INT,
quarter INT,
created_at STRING,
pipeline_run_id STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/opt/hive_data/gold/warehouse'
TBLPROPERTIES ("skip.header.line.count"="1");


DROP TABLE IF EXISTS dim_dam_ext;

CREATE EXTERNAL TABLE dim_dam_ext(
dam_id INT,
dam_name STRING,
region STRING,
dam_owner STRING,
dam_capacity DOUBLE,
dam_dead_storage DOUBLE,
created_at STRING,
source_system STRING,
pipeline_run_id STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/opt/hive_data/gold/warehouse'
TBLPROPERTIES ("skip.header.line.count"="1");


DROP TABLE IF EXISTS dim_station_ext;

CREATE EXTERNAL TABLE dim_station_ext(
station_id INT,
wmo_station_number STRING,
station_name_thai STRING,
station_name_english STRING,
province STRING,
latitude DOUBLE,
longitude DOUBLE,
created_at STRING,
source_system STRING,
pipeline_run_id STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/opt/hive_data/gold/warehouse'
TBLPROPERTIES ("skip.header.line.count"="1");


DROP TABLE IF EXISTS dim_location_ext;

CREATE EXTERNAL TABLE dim_location_ext(
location_id INT,
tb_idn STRING,
tb_tn STRING,
ap_idn STRING,
ap_tn STRING,
pv_idn STRING,
pv_tn STRING,
re_nesdb STRING,
re_royin STRING,
lat DOUBLE,
long DOUBLE,
created_at STRING,
source_system STRING,
pipeline_run_id STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/opt/hive_data/gold/warehouse'
TBLPROPERTIES ("skip.header.line.count"="1");


-- FACT TABLES

DROP TABLE IF EXISTS fact_flood_risk_ext;

CREATE EXTERNAL TABLE fact_flood_risk_ext(
risk_id INT,
Province STRING,
risk_date STRING,
max_rainfall_24hr DOUBLE,
avg_rainfall_24hr DOUBLE,
weather_station_count INT,
max_dam_storage DOUBLE,
avg_dam_storage DOUBLE,
dam_count INT,
high_storage_dam_count INT,
total_flood_area DOUBLE,
flood_event_count DOUBLE,
past_flood_event BOOLEAN,
risk_score INT,
risk_level STRING,
pipeline_run_id STRING,
processed_at STRING,
source_system STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/opt/hive_data/gold/detail'
TBLPROPERTIES ("skip.header.line.count"="1");