
import os
import time
import logging
import requests

logger = logging.getLogger(__name__)

BASE_URL = "https://opensky-network.org/api"
TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/opensky-network/"
    "protocol/openid-connect/token"
)


class OpenSkyClient:

    def __init__(self):

        self.client_id = os.environ["OPENSKY_CLIENT_ID"]
        self.client_secret = os.environ["OPENSKY_CLIENT_SECRET"]

        self.session = requests.Session()
        self.token = None
        self.token_expiry = 0

    def authenticate(self, force_refresh=False):

        if not force_refresh and self.token and time.time() < self.token_expiry:
            return

        response = self.session.post(
            TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
            timeout=(5, 20),
        )

        response.raise_for_status()

        token_data = response.json()

        self.token = token_data["access_token"]
        self.token_expiry = (
            time.time() + token_data.get("expires_in", 1800) - 60
        )

        logger.info("OpenSky authentication successful")

    def get(self, endpoint, params=None, max_attempts=4):

        self.authenticate()

        url = f"{BASE_URL}/{endpoint}"

        for attempt in range(max_attempts):

            try:

                response = self.session.get(
                    url,
                    params=params,
                    headers={
                        "Authorization": f"Bearer {self.token}"
                    },
                    timeout=(5, 30),
                )

                # Refresh expired token once
                if response.status_code == 401 and attempt == 0:
                    self.authenticate(force_refresh=True)
                    continue

                # Rate limit handling
                if response.status_code == 429:

                    retry_after = response.headers.get(
                        "X-Rate-Limit-Retry-After-Seconds"
                    )

                    if retry_after is None:
                        retry_after = response.headers.get(
                            "Retry-After", "60"
                        )

                    wait_seconds = int(retry_after)

                    if wait_seconds > 60:
                        raise RuntimeError(
                            f"OpenSky rate limited. "
                            f"Retry after {wait_seconds} seconds."
                        )

                    if attempt == max_attempts - 1:
                        response.raise_for_status()

                    logger.warning(
                        "Rate limited. Waiting %s seconds",
                        wait_seconds,
                    )

                    time.sleep(wait_seconds)
                    continue

                # Temporary server errors
                if response.status_code in (500, 502, 503, 504):

                    if attempt == max_attempts - 1:
                        response.raise_for_status()

                    time.sleep(2 ** attempt)
                    continue

                response.raise_for_status()

                logger.info(
                    "OpenSky request successful. Remaining credits: %s",
                    response.headers.get("X-Rate-Limit-Remaining"),
                )

                return response.json()

            except (requests.Timeout, requests.ConnectionError):

                if attempt == max_attempts - 1:
                    raise

                wait_seconds = 2 ** attempt

                logger.warning(
                    "Connection failed. Retrying in %s seconds",
                    wait_seconds,
                )

                time.sleep(wait_seconds)

        raise RuntimeError("OpenSky request failed")

    def close(self):
        self.session.close()
