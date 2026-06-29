"""
Reddit Data Pipeline - Airflow DAG
Orchestrates the extraction, transformation, and aggregation of Reddit data
through Bronze → Silver → Gold medallion architecture
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from dotenv import load_dotenv

# Import task functions
from extract_reddit import extract_reddit
from silver_transform import run_silver
from gold_aggregate import run_gold

# Load environment variables
load_dotenv()

# Default arguments for all tasks
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# Define the DAG
with DAG(
    dag_id='reddit_pipeline',
    default_args=default_args,
    description='Reddit data pipeline with Bronze/Silver/Gold medallion architecture',
    schedule_interval='@daily',  # Run once per day at midnight
    catchup=False,  # Don't backfill historical runs
    tags=['reddit', 'data-engineering', 'delta-lake'],
) as dag:

    # Task 1: Extract raw data from Reddit API (COMMENTED OUT - using sample data)
    # extract_task = PythonOperator(
    #     task_id='extract_reddit',
    #     python_callable=extract_reddit,
    #     op_kwargs={'execution_date': '{{ ds }}'},  # Airflow execution date (YYYY-MM-DD)
    #     provide_context=True,
    # )

    # Task 2: Transform bronze to silver (cleaning, type casting)
    silver_task = PythonOperator(
        task_id='silver_transform',
        python_callable=run_silver,
        op_kwargs={'execution_date': '{{ ds }}'},
        provide_context=True,
    )

    # Task 3: Aggregate silver to gold (metrics, aggregations)
    gold_task = PythonOperator(
        task_id='gold_aggregate',
        python_callable=run_gold,
        op_kwargs={'execution_date': '{{ ds }}'},
        provide_context=True,
    )

    # Define task dependencies: silver → gold (skip extract, use existing sample data)
    # Original: extract_task >> silver_task >> gold_task
    silver_task >> gold_task
