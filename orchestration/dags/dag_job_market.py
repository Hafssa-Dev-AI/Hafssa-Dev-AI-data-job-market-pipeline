from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
import sys
from pathlib import Path

# project root = two folders above this file (orchestration/dags/ -> repo root)
PROJECT_ROOT = Path(__file__).resolve().parents[2]
PYTHON_ENV = sys.executable                                  # the Python running Airflow
SCRAPER_PATH = PROJECT_ROOT / "scraping" / "scraper.py"
PYSPARK_PATH = PROJECT_ROOT / "processing" / "pretraitement_pyspark.py"
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'pipeline_job_market_maroc',
    default_args=default_args,
    description='Pipeline automatique : Scraping et PySpark vers MinIO',
    schedule="@hourly", 
    catchup=False,
) as dag:

    # Tâche 1 : Lancement du Scraper
    run_scraping = BashOperator(
        task_id='execution_scraper',
        bash_command=f"{PYTHON_ENV} {SCRAPER_PATH}",
    )

    # Tâche 2 : Lancement de PySpark
    run_processing = BashOperator(
        task_id='execution_pyspark',
        bash_command=f"{PYTHON_ENV} {PYSPARK_PATH}",
    )

    run_scraping >> run_processing
