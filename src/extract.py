import configparser
import os
from pathlib import Path
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests


def extract() -> bytes:
    yesterday = datetime.now(
        ZoneInfo("Europe/Madrid")
    ) - timedelta(days=1)

    date_str = yesterday.strftime("%d-%m-%Y")

    base_url = os.getenv("FUEL_PRICES_URL")

    if not base_url:
        config = configparser.ConfigParser()

        config_path = (
            Path(__file__).resolve().parents[1]
            / "resources"
            / "application.conf"
        )

        if not config.read(config_path, encoding="utf-8"):
            raise FileNotFoundError(f"Config not found: {config_path}")

        base_url = config["API"]["url"]

    url = f"{base_url.rstrip('/')}/{date_str}"

    response = requests.get(
        url,
        headers={"Accept": "application/json"},
        timeout=60
    )
    response.raise_for_status()

    data = response.json()

    if not data.get("ListaEESSPrecio"):
        raise ValueError(f"API returned no gas stations for {date_str}")

    return response.content
