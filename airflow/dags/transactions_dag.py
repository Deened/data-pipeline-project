from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="transactions_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False
) as dag:

    run_etl = BashOperator(
        task_id="run_etl_script",
        bash_command="python /opt/airflow/scripts/extract_load.py"
    )
run_dbt = BashOperator(
    task_id="run_dbt_models",
    bash_command="cd /opt/airflow/dbt/my_dbt_project && dbt run",
)
run_etl >> run_dbt
