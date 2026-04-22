from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="batch_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False
) as dag:

    batch_etl = BashOperator(
        task_id="batch_etl",
        bash_command="""
        spark-submit /home/ubuntu/etl-stream/consumers/batch_etl.py
        """
    )

    final_etl = BashOperator(
        task_id="final_etl",
        bash_command="""
        spark-submit /home/ubuntu/etl-stream/consumers/final_etl.py
        """
    )

    # VERY IMPORTANT (dependency)
    batch_etl >> final_etl
