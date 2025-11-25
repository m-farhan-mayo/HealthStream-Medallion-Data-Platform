from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'retries': 1,
}

with DAG(
    dag_id='dbt_orchestration_dag',
    start_date=datetime(2024, 1, 1),   # <-- FIXED
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args
) as dag:

    run_silver = BashOperator(
        task_id='run_dbt_silver',
        bash_command='cd /opt/airflow && dbt run --select silver.*'
    )

    run_gold = BashOperator(
        task_id='run_dbt_gold',
        bash_command='cd /opt/airflow && dbt run --select gold.*'
    )

    run_silver >> run_gold
