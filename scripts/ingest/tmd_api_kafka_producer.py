import json
import time
import requests
import xml.etree.ElementTree as ET
from datetime import datetime
from kafka import KafkaProducer

from scripts.utils.config import TMD_API_URL, PIPELINE_RUN_ID
from scripts.utils.helpers import setup_logger

logger = setup_logger("tmd_api_kafka_producer")

REQUEST_TIMEOUT = 90
MAX_RETRIES = 3
RETRY_SLEEP_SECONDS = 10


def parse_float(value):
    if value is None or value == "":
        return None
    try:
        return float(value)
    except ValueError:
        return None


def fetch_tmd_api():
    last_error = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            logger.info(
                "Calling TMD API attempt %s/%s: %s",
                attempt,
                MAX_RETRIES,
                TMD_API_URL,
            )

            response = requests.get(TMD_API_URL, timeout=REQUEST_TIMEOUT)
            response.raise_for_status()

            logger.info("TMD API response received successfully")
            return response.text

        except requests.exceptions.RequestException as e:
            last_error = e
            logger.warning(
                "TMD API request failed on attempt %s/%s: %s",
                attempt,
                MAX_RETRIES,
                e,
            )

            if attempt < MAX_RETRIES:
                logger.info("Waiting %s seconds before retry", RETRY_SLEEP_SECONDS)
                time.sleep(RETRY_SLEEP_SECONDS)

    raise RuntimeError(f"TMD API failed after {MAX_RETRIES} attempts: {last_error}")


def extract_records_from_xml(xml_text):
    root = ET.fromstring(xml_text)

    ingested_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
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
            "source_system": "TMD_API",
            "ingested_at": ingested_at,
            "pipeline_run_id": PIPELINE_RUN_ID,
            "raw_file_name": "TMD_API_Weather3Hours_V2",
        }

        records.append(record)

    return records


def send_records_to_kafka(records):
    if not records:
        logger.warning("No TMD records extracted from API response")
        return

    producer = KafkaProducer(
        bootstrap_servers="kafka:29092",
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    logger.info("Sending %s TMD API records to Kafka topic weather_tmd", len(records))

    for record in records:
        producer.send("weather_tmd", value=record)

    producer.flush()
    producer.close()

    logger.info("Finished sending TMD API records to Kafka")


def main():
    xml_text = fetch_tmd_api()
    records = extract_records_from_xml(xml_text)
    logger.info("Extracted %s TMD API records", len(records))
    send_records_to_kafka(records)


if __name__ == "__main__":
    main()