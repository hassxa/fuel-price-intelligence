import os
import sys
import configparser
from pathlib import Path
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# --------------------------------------------------
# 1. Environment and Spark session
# --------------------------------------------------

is_glue = "--JOB_NAME" in sys.argv

if is_glue:
    # AWS Glue provides Spark and IAM credentials
    spark = SparkSession.builder.appName("FuelPriceGold").getOrCreate()

else:
    # Local Windows environment
    spark = (
        SparkSession.builder
        .appName("FuelPriceGold")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.4.2"
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider"
        )
        .getOrCreate()
    )

try:
    # --------------------------------------------------
    # 2. Configuration
    # --------------------------------------------------

    if is_glue:
        from awsglue.utils import getResolvedOptions

        args = getResolvedOptions(
            sys.argv,
            ["S3_BUCKET", "SILVER_PREFIX", "GOLD_PREFIX"]
        )

        bucket_name = args["S3_BUCKET"]
        silver_prefix = args["SILVER_PREFIX"]
        gold_prefix = args["GOLD_PREFIX"]
        protocol = "s3"

    else:
        config = configparser.ConfigParser()

        config_path = (
            Path(__file__).resolve().parents[1]
            / "resources"
            / "application.conf"
        )

        if not config.read(config_path, encoding="utf-8"):
            raise FileNotFoundError(f"Config not found: {config_path}")

        bucket_name = os.getenv(
            "S3_BUCKET", config["AWS"]["bucket"]
        )
        silver_prefix = os.getenv(
            "SILVER_PREFIX", config["S3"]["silver_prefix"]
        )
        gold_prefix = os.getenv(
            "GOLD_PREFIX", config["S3"]["gold_prefix"]
        )
        protocol = "s3a"

    silver_prefix = silver_prefix.strip("/")
    gold_prefix = gold_prefix.strip("/")

    # --------------------------------------------------
    # 3. Read Silver Parquet
    # --------------------------------------------------

    yesterday = (
        datetime.now(ZoneInfo("Europe/Madrid"))
        - timedelta(days=1)
    )

    year = yesterday.strftime("%Y")
    month = yesterday.strftime("%m")
    day = yesterday.strftime("%d")

    silver_path = (
        f"{protocol}://{bucket_name}/{silver_prefix}/"
        f"year={year}/month={month}/day={day}/"
    )

    print(f"Reading Silver: {silver_path}")

    df_silver = spark.read.parquet(silver_path)

    # --------------------------------------------------
    # 4. Calculate daily province metrics
    # --------------------------------------------------

    daily_province_prices = (
        df_silver
        .groupBy("data_date", "province")
        .agg(
            F.avg("gasoline_95_e5").alias("gasoline_95_e5_avg"),
            F.min("gasoline_95_e5").alias("gasoline_95_e5_min"),
            F.max("gasoline_95_e5").alias("gasoline_95_e5_max"),
            F.count("gasoline_95_e5").alias("gasoline_95_e5_count"),

            F.avg("diesel_a").alias("diesel_a_avg"),
            F.min("diesel_a").alias("diesel_a_min"),
            F.max("diesel_a").alias("diesel_a_max"),
            F.count("diesel_a").alias("diesel_a_count")
        )
    )

    # --------------------------------------------------
    # 5. Validate Gold
    # --------------------------------------------------

    gold_count = daily_province_prices.count()
    print(f"Gold province records: {gold_count}")

    if gold_count == 0:
        raise ValueError("Gold contains no province records")

    daily_province_prices.show(10, truncate=False)

    # --------------------------------------------------
    # 6. Write Gold Parquet to S3
    # --------------------------------------------------

    output_path = (
        f"{protocol}://{bucket_name}/{gold_prefix}/"
        f"daily-province-prices/"
        f"year={year}/month={month}/day={day}/"
    )

    (
        daily_province_prices.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"Gold saved successfully: {output_path}")

finally:
    spark.stop()
