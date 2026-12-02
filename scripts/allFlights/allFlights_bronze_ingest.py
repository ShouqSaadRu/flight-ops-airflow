import json
from pathlib import Path
import pendulum
import logging

from scripts.client import OpenSkyClient

logger = logging.getLogger(__name__)


#URL = "https://opensky-network.org/api/flights/all"
#params = {
 #   "begin": 1796143989,
 #   "end": 1796147589
#}

DATA_PATH = Path("/opt/airflow/data/allFlights_bronze")

def run_bronze_ingestion(**context):
    end = pendulum.now("UTC").start_of("hour")

    # previous completed hour
    begin = end.subtract(hours=2)

    begin_timestamp = int(begin.timestamp())
    end_timestamp = int(end.timestamp())

    logger.info(
        "Fetching flights from %s to %s",
        begin,
        end
    )
    client = OpenSkyClient()

    try:
        data = client.get(
            "flights/all",
            params={
                "begin": begin_timestamp,
                "end": end_timestamp
            }
        )

        if not isinstance(data, list):
            raise ValueError("Invalid OpenSky response: expected a list")

        if data and not isinstance(data[0], dict):
            raise ValueError("Invalid flight record format")

        DATA_PATH.mkdir(parents=True, exist_ok=True)

        timestamp = pendulum.now(
            "Asia/Riyadh"
        ).format("YYYYMMDDHHmmss")

        path = DATA_PATH / f"flights_{timestamp}.json"

        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)

        logger.info("Retrieved flights: %s", len(data))
        logger.info("Bronze file: %s", path)

        context["ti"].xcom_push(
             key="allFlights_bronze_file",
             value=str(path)
            )

    finally:
        client.close()
