import sys
from pathlib import Path
from datetime import  timedelta, datetime
from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import ( SQLExecuteQueryOperator )

# docker compose restart airflow-dag-processor

AIRFLOW_HOME = Path("/opt/airflow")
 
if str(AIRFLOW_HOME) not in sys.path:
    sys.path.insert(0, str(AIRFLOW_HOME))

from scripts.allFlights.allFlights_bronze_ingest import run_bronze_ingestion
from scripts.allFlights.allFlights_silver_transform import run_silver_transform
from scripts.allFlights.allFlights_gold import run_gold_transform

defualt_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay" : timedelta(minutes=5),
}


@dag(
    dag_id = "allflights_ops_dag",
    default_args = defualt_args,
    start_date = datetime(2026,1,1),
    schedule = "0 * * * *", #None,  #"0 * * * *" 
    catchup = False,
    template_searchpath="/opt/airflow/sql",
    max_active_runs=1,
)
def allFlights():

        bronze = PythonOperator(
            task_id = "bronze_ingest",
            python_callable = run_bronze_ingestion,
    )

        silver = PythonOperator(
            task_id = "silver_transform",
            python_callable = run_silver_transform
    )
        
        gold = PythonOperator(
            task_id = "gold",
            python_callable = run_gold_transform
    )

        bronze >> silver >> gold
allFlights()