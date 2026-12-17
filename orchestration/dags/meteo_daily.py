"""Daily analysis of the complete real Intel Berkeley MQTT/Kafka replay."""
import os
import re
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

RUN_ID = os.getenv('METEO_DATASET_RUN_ID', 'intel-complete-v1')
if not re.fullmatch(r'[a-zA-Z0-9_-]{1,80}', RUN_ID):
    raise ValueError('Invalid METEO_DATASET_RUN_ID')
PREFIX = f'replays/{RUN_ID}/meteo/'
BRONZE = f's3a://bronze/{PREFIX}'
SILVER = f's3a://silver/{PREFIX}'
GOLD = f's3a://gold/{PREFIX}'
ANALYTICS = f's3a://gold/data_processing/{RUN_ID}'
EXEC = (
    f'docker exec -e ATMOS_FIXED_HOUR=1 -e METEO_DATASET_RUN_ID={RUN_ID} '
    f'-e BRONZE_PATH={BRONZE} -e SILVER_PATH={SILVER} '
    f'-e GOLD_HUDI_PATH={GOLD} -e QUALITY_BASE={ANALYTICS} atmosiq6.0-spark'
)
SPARK = f'{EXEC} /opt/spark/bin/spark-submit --master local[2] --driver-memory 2g'

with DAG(
    dag_id='meteo_daily',
    description='Dataset reel verifie -> Hudi -> qualite/MLlib -> PostgreSQL -> Grafana',
    start_date=datetime.strptime(RUN_ID[6:], "%Y%m%d-%H%M%S") if re.fullmatch(r"intel-\d{8}-\d{6}", RUN_ID) else datetime(2026, 1, 1), schedule="0 2 * * *", catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args={'owner': 'atmosiq', 'retries': 1, 'retry_delay': timedelta(minutes=1)},
    tags=['atmosiq', 'intel-berkeley', 'real-data'],
) as dag:
    check_bronze = BashOperator(task_id='check_bronze', bash_command=f'{EXEC} python3 /opt/atmosiq/data-storage/jobs/check_dataset.py')
    storage = BashOperator(task_id='verified_silver_gold', bash_command=f'{SPARK} /opt/atmosiq/data-storage/jobs/process_dataset.py --replay-id {RUN_ID} --output-dir /tmp/atmosiq6.0-kafka-results')
    quality_and_stats = BashOperator(
        task_id='quality_and_stats',
        bash_command=f'{SPARK} /opt/atmosiq/data_processing/quality_and_processing.py --source bronze --min-temperature 0 --max-temperature 45 --input {BRONZE} --silver-input {SILVER} --output-base {ANALYTICS}',
    )
    forecast = BashOperator(
        task_id='forecast',
        bash_command=f'{SPARK} /opt/atmosiq/data_processing/temperature_forecast.py --source silver --input {SILVER} --output-base {ANALYTICS} --model-path {ANALYTICS}/temperature_model',
    )
    load_postgres = BashOperator(
        task_id='load_postgres',
        bash_command=(
            f'{SPARK} '
            '/opt/atmosiq/orchestration/spark_jobs/load_postgres.py'
        ),
    )
    create_views = BashOperator(
        task_id='create_views',
        bash_command='docker exec atmosiq6.0-postgres psql -U atmos -d meteo -v ON_ERROR_STOP=1 -f /sql/views_real.sql',
    )
    check_bronze >> storage >> quality_and_stats >> forecast >> load_postgres >> create_views
