from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Chemins absolus fixes pour éviter les erreurs d'imbrication
PYTHON_ENV = "/home/hafssa/venv/bin/python3"
SCRAPER_PATH = "/home/hafssa/data-job-market-morocco/scraping/scraper.py"
PYSPARK_PATH = "/home/hafssa/data-job-market-morocco/processing/pretraitement_pyspark.py"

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
