import configparser
from pathlib import Path

import requests


def extract():
    config = configparser.ConfigParser()

    config_path = (
        Path(__file__).resolve().parents[1]
        / "resources"
        / "application.conf"
    )

    if not config.read(config_path, encoding="utf-8"):
        raise FileNotFoundError(f"Config not found: {config_path}")

    url = config["API"]["url"]

    response = requests.get(url, timeout=60)
    response.raise_for_status()

    return response.content