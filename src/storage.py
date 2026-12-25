import os
import json
import configparser
from pathlib import Path
from datetime import datetime, date

import boto3


# --------------------------------------------------
# 1. Upload JSON to S3 Bronze
# --------------------------------------------------

def upload_to_s3(
    json_content: bytes,
    expected_date: date | None = None
) -> str:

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
            raise FileNotFoundError(
                f"Config not found: {config_path}"
            )

        bucket_name = bucket_name or config["AWS"]["bucket"]
        region = region or config["AWS"]["region"]

    # Parse JSON content
    data = json.loads(json_content)

    data_date = datetime.strptime(
        data["Fecha"], "%d/%m/%Y %H:%M:%S"
    ).date()

    # Validate processing date
    if expected_date is not None:
        if data_date != expected_date:
            raise ValueError(
                f"JSON date {data_date} does not match "
                f"expected date {expected_date}"
            )

    # Build date partitions
    year = data_date.strftime("%Y")
    month = data_date.strftime("%m")
    day = data_date.strftime("%d")

    filename = f"prices_{data_date.strftime('%Y%m%d')}.json"

    s3_key = (
        f"bronze/gas-stations/"
        f"year={year}/month={month}/day={day}/"
        f"{filename}"
    )

    # Upload data to S3
    s3 = boto3.client(
        "s3",
        region_name=region
    )

    s3.put_object(
        Bucket=bucket_name,
        Key=s3_key,
        Body=json_content,
        ContentType="application/json"
    )

    print(f"Bronze saved: s3://{bucket_name}/{s3_key}")

    return s3_key
