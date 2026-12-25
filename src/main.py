import argparse

from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

from extract import extract
from storage import upload_to_s3


# --------------------------------------------------
# 1. Process fuel prices for a specific date
# --------------------------------------------------

def main(processing_date: date | None = None):

    if processing_date is None:
        processing_date = (
            datetime.now(ZoneInfo("Europe/Madrid"))
            - timedelta(days=1)
        ).date()

    yesterday = (
        datetime.now(ZoneInfo("Europe/Madrid"))
        - timedelta(days=1)
    ).date()

    if processing_date > yesterday:
        raise ValueError(
            "Processing date cannot be later than yesterday"
        )

    print(f"Processing date: {processing_date}")

    # Extract from API
    json_content = extract(processing_date)

    # Upload to Bronze
    s3_key = upload_to_s3(
        json_content,
        expected_date=processing_date
    )

    print(f"Extracted {len(json_content)} bytes")
    print(f"Content saved in {s3_key}")

    return s3_key


# --------------------------------------------------
# 2. AWS Lambda handler
# --------------------------------------------------

def lambda_handler(event, context):

    event = event or {}

    if event.get("processing_date"):
        processing_date = date.fromisoformat(
            event["processing_date"]
        )
    else:
        processing_date = None

    s3_key = main(processing_date)

    return {
        "statusCode": 200,
        "s3_key": s3_key
    }


# --------------------------------------------------
# 3. Local execution
# --------------------------------------------------

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Extract fuel prices to S3 Bronze"
    )

    parser.add_argument(
        "--date",
        type=date.fromisoformat,
        default=None,
        help="Processing date in YYYY-MM-DD format"
    )

    args = parser.parse_args()

    main(args.date)
