import configparser
import os
from pathlib import Path
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

import requests


# --------------------------------------------------
# 1. Extract fuel prices from API
# --------------------------------------------------

def extract(processing_date: date | None = None) -> bytes:

    # Default: yesterday in Spain
    if processing_date is None:
        processing_date = (
            datetime.now(ZoneInfo("Europe/Madrid"))
            - timedelta(days=1)
        ).date()

    date_str = processing_date.strftime("%d-%m-%Y")

    # Read API URL from environment or config
    base_url = os.getenv("FUEL_PRICES_URL")

    if not base_url:
        config = configparser.ConfigParser()

        config_path = (
            Path(__file__).resolve().parents[1]
            / "resources"
            / "application.conf"
        )

        if not config.read(config_path, encoding="utf-8"):
            raise FileNotFoundError(
                f"Config not found: {config_path}"
            )

        base_url = config["API"]["url"]

    url = f"{base_url.rstrip('/')}/{date_str}"

    print(f"Extracting fuel prices for {date_str}")

    # Request data
    response = requests.get(
        url,
        headers={"Accept": "application/json"},
        timeout=60
    )

    response.raise_for_status()

    data = response.json()

    # Validate response
    if not data.get("ListaEESSPrecio"):
        raise ValueError(
            f"API returned no gas stations for {date_str}"
        )

    if "Fecha" not in data:
        raise ValueError("API response contains no Fecha")

    response_date = datetime.strptime(
        data["Fecha"], "%d/%m/%Y %H:%M:%S"
    ).date()

    if response_date != processing_date:
        raise ValueError(
            f"Unexpected response date: {response_date}. "
            f"Expected: {processing_date}"
        )

    print(
        f"Extracted {len(data['ListaEESSPrecio'])} stations"
    )

    return response.content
