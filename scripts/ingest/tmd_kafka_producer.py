import json
import xml.etree.ElementTree as ET
from datetime import datetime
from kafka import KafkaProducer

from scripts.utils.config import TMD_RAW_XML, PIPELINE_RUN_ID
from scripts.utils.helpers import setup_logger

logger = setup_logger("tmd_kafka_producer")


def parse_float(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except ValueError:
        return None


def extract_records(xml_path):
    tree = ET.parse(xml_path)
    root = tree.getroot()

    ingested_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    raw_file_name = xml_path.name

    records = []

    for station in root.findall(".//Station"):
        obs = station.find("Observation")
        if obs is None:
            continue

        record = {
            "WmoStationNumber": station.findtext("WmoStationNumber"),
            "StationNameThai": station.findtext("StationNameThai"),
            "StationNameEnglish": station.findtext("StationNameEnglish"),
            "Province": station.findtext("Province"),
            "Latitude": parse_float(station.findtext("Latitude")),
            "Longitude": parse_float(station.findtext("Longitude")),
            "DateTime": obs.findtext("DateTime"),
            "StationPressure": parse_float(obs.findtext("StationPressure")),
            "MeanSeaLevelPressure": parse_float(obs.findtext("MeanSeaLevelPressure")),
            "AirTemperature": parse_float(obs.findtext("AirTemperature")),
            "DewPoint": parse_float(obs.findtext("DewPoint")),
            "RelativeHumidity": parse_float(obs.findtext("RelativeHumidity")),
            "VaporPressure": parse_float(obs.findtext("VaporPressure")),
            "LandVisibility": parse_float(obs.findtext("LandVisibility")),
            "WindDirection": obs.findtext("WindDirection"),
            "WindSpeed": parse_float(obs.findtext("WindSpeed")),
            "Rainfall": parse_float(obs.findtext("Rainfall")),
            "Rainfall24Hr": parse_float(obs.findtext("Rainfall24Hr")),

            # metadata
            "source_system": "TMD",
            "ingested_at": ingested_at,
            "pipeline_run_id": PIPELINE_RUN_ID,
            "raw_file_name": raw_file_name,
        }

        records.append(record)

    return records


def main():
    producer = KafkaProducer(
        bootstrap_servers="kafka:29092",
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8")
    )

    records = extract_records(TMD_RAW_XML)
    logger.info("Sending %s TMD records to Kafka topic weather_tmd", len(records))

    for record in records:
        producer.send("weather_tmd", value=record)

    producer.flush()
    logger.info("Finished sending TMD records to Kafka")


if __name__ == "__main__":
    main()