import os
import json
import configparser
from pathlib import Path
from datetime import datetime

import boto3


def upload_to_s3(json_content: bytes) -> str:
    bucket_name = os.getenv("S3_BUCKET")
    region = os.getenv("AWS_REGION")

    if not bucket_name or not region:
        config = configparser.ConfigParser()

        config_path = (
            Path(__file__).resolve().parents[1]
            / "resources"
            / "application.conf"
        )

        if not config.read(config_path, encoding="utf-8"):
            raise FileNotFoundError(f"Config not found: {config_path}")

        bucket_name = bucket_name or config["AWS"]["bucket"]
        region = region or config["AWS"]["region"]

    s3 = boto3.client("s3", region_name=region)

    data = json.loads(json_content)
    data_date = datetime.strptime(
        data["Fecha"], "%d/%m/%Y %H:%M:%S"
    )

    year = data_date.strftime("%Y")
    month = data_date.strftime("%m")
    day = data_date.strftime("%d")

    filename = f"prices_{data_date.strftime('%Y%m%d')}.json"

    s3_key = (
        f"bronze/gas-stations/"
        f"year={year}/month={month}/day={day}/"
        f"{filename}"
    )

    s3.put_object(
        Bucket=bucket_name,
        Key=s3_key,
        Body=json_content,
        ContentType="application/json"
    )

    return s3_key
