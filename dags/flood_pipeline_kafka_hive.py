from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


default_args = {
    "owner": "data-engineering-team",
    "depends_on_past": False,

    # Workflow-level retry handling
    # ใช้ร่วมกับ retry logic ใน tmd_api_kafka_producer.py
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="flood_risk_monitoring_pipeline_v2",
    description="End-to-end Flood Risk Monitoring Pipeline: Kafka, Bronze, Silver, Gold, Process DB",
    default_args=default_args,
    start_date=datetime(2026, 4, 1),

    # TMD Weather API updates every 3 hours,
    # so the DAG schedule is aligned with the source refresh frequency.
    schedule_interval="0 */3 * * *",

    catchup=False,
    max_active_runs=1,
    tags=["flood", "kafka", "bronze", "silver", "gold", "process-db", "power-bi"],
) as dag:

    start_pipeline = BashOperator(
        task_id="start_pipeline",
        bash_command="echo 'Starting Flood Risk Monitoring Pipeline V2'",
    )

    tmd_kafka_producer = BashOperator(
        task_id="ingest_tmd_to_kafka",
        bash_command="python /opt/airflow/scripts/ingest/tmd_api_kafka_producer.py",
    )

    tmd_kafka_consumer = BashOperator(
        task_id="consume_tmd_kafka_to_bronze",
        bash_command="python /opt/airflow/scripts/ingest/tmd_kafka_consumer_to_bronze.py",
    )

    ingest_rid = BashOperator(
        task_id="ingest_rid_to_bronze",
        bash_command="python /opt/airflow/scripts/ingest/ingest_rid.py",
    )

    ingest_gistda = BashOperator(
        task_id="ingest_gistda_to_bronze",
        bash_command="python /opt/airflow/scripts/ingest/ingest_gistda.py",
    )

    bronze_to_silver = BashOperator(
        task_id="transform_bronze_to_silver_with_dq",
        bash_command="python /opt/airflow/scripts/transform/bronze_to_silver.py",
    )

    silver_to_gold = BashOperator(
        task_id="build_gold_star_schema",
        bash_command="python /opt/airflow/scripts/gold/silver_to_gold.py",
    )

    load_gold_to_process_db = BashOperator(
        task_id="load_gold_to_process_db",
        bash_command="python /opt/airflow/scripts/load/load_gold_to_postgres.py",
    )

    validate_outputs = BashOperator(
        task_id="validate_gold_outputs",
        bash_command="""
        test -f /opt/airflow/gold/warehouse/dim_date.csv &&
        test -f /opt/airflow/gold/warehouse/dim_region.csv &&
        test -f /opt/airflow/gold/warehouse/dim_dam.csv &&
        test -f /opt/airflow/gold/warehouse/dim_station.csv &&
        test -f /opt/airflow/gold/warehouse/dim_location.csv &&
        test -f /opt/airflow/gold/warehouse/fact_dam_daily.csv &&
        test -f /opt/airflow/gold/warehouse/fact_weather_daily.csv &&
        test -f /opt/airflow/gold/warehouse/fact_flood_event.csv &&
        test -f /opt/airflow/gold/detail/fact_flood_risk.csv &&
        echo 'Gold warehouse outputs validated successfully'
        """,
    )

    monitoring_report = BashOperator(
        task_id="generate_monitoring_report",
        bash_command="python /opt/airflow/scripts/utils/monitoring.py",
    )

    end_pipeline = BashOperator(
        task_id="end_pipeline",
        bash_command="echo 'Flood Risk Monitoring Pipeline V2 completed successfully'",
    )

    # Parallel ingestion
    start_pipeline >> [tmd_kafka_producer, ingest_rid, ingest_gistda]

    # TMD streaming path
    tmd_kafka_producer >> tmd_kafka_consumer

    # Integration after all ingestion tasks
    [tmd_kafka_consumer, ingest_rid, ingest_gistda] >> bronze_to_silver

    # Transformation, warehouse loading, validation, and monitoring
    bronze_to_silver >> silver_to_gold
    silver_to_gold >> load_gold_to_process_db >> validate_outputs >> monitoring_report >> end_pipeline