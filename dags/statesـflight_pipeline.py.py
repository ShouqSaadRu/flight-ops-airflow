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

from scripts.states.states_bronze_ingest import run_bronze_ingestion
from scripts.states.states_silver_transform import run_silver_transform

defualt_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay" : timedelta(minutes=5),
}


@dag(
    dag_id = "states_ops_dag",
    default_args = defualt_args,
    start_date = datetime(2026,1,1),
    schedule = None,
    catchup = False,
    template_searchpath="/opt/airflow/sql",
    max_active_runs=1,
)
def states():

        bronze = PythonOperator(
            task_id = "bronze_ingest",
            python_callable = run_bronze_ingestion,
    )



        silver = PythonOperator(
            task_id = "silver_transform",
            python_callable = run_silver_transform
    )
        

        gold_flight_overview = SQLExecuteQueryOperator(
            task_id="gold_flight_overview",
            conn_id="opensky_postgres",
            sql="gold/gold_flight_overview.sql",)
        

        gold_aircraft_positions = SQLExecuteQueryOperator(
            task_id="gold_aircraft_positions",
            conn_id="opensky_postgres",
            sql="gold/gold_aircraft_positions.sql",)
        
        gold_country_analytics = SQLExecuteQueryOperator(
            task_id="gold_country_analytics",
            conn_id="opensky_postgres",
            sql="gold/gold_country_analytics.sql",)

        bronze >> silver >> [gold_flight_overview,gold_aircraft_positions, gold_country_analytics]
states()