import json
from pathlib import Path
import pendulum
import logging

from scripts.client import OpenSkyClient

logger = logging.getLogger(__name__)


#URL = "https://opensky-network.org/api/states/all"

DATA_PATH = Path("/opt/airflow/data/states_bronze")

def run_bronze_ingestion(**context):


    client = OpenSkyClient()

    try:
        data = client.get("states/all")

        if not isinstance(data, dict):
            raise ValueError("Invalid OpenSky response")

        if "time" not in data or "states" not in data:
            raise ValueError("Missing required response fields")

        states = data["states"] or []

        DATA_PATH.mkdir(parents=True, exist_ok=True)

        timestamp = pendulum.now("Asia/Riyadh").format("YYYYMMDDHHmmss")

        path = DATA_PATH / f"flights_{timestamp}.json"


        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f)

        logger.info(
            "Bronze ingestion completed. Aircraft: %s",
            len(states),
        )

        logger.info("Bronze file: %s", path)

        context["ti"].xcom_push(
            key="states_bronze_file",
            value=str(path),
        )


    finally:
        client.close()
