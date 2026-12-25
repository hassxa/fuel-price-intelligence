import os
import sys
import argparse
import configparser
from pathlib import Path
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. Spark session
# --------------------------------------------------

is_glue = "--JOB_NAME" in sys.argv

if is_glue:
    spark = SparkSession.builder.appName("FuelPriceGold").getOrCreate()
else:
    spark = (
        SparkSession.builder
        .appName("FuelPriceGold")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.2")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider"
        )
        .getOrCreate()
    )


# --------------------------------------------------
# 2. Reusable transformations
# --------------------------------------------------

def valid_area(df, column_name):
    return df.filter(
        F.col(column_name).isNotNull()
        & (F.trim(F.col(column_name)) != "")
    )


def calculate_metrics(df, group_columns):
    return df.groupBy(*group_columns).agg(
        F.avg("gasoline_95_e5").alias("gasoline_95_e5_avg"),
        F.min("gasoline_95_e5").alias("gasoline_95_e5_min"),
        F.max("gasoline_95_e5").alias("gasoline_95_e5_max"),
        F.count("gasoline_95_e5").alias("gasoline_95_e5_count"),
        F.avg("diesel_a").alias("diesel_a_avg"),
        F.min("diesel_a").alias("diesel_a_min"),
        F.max("diesel_a").alias("diesel_a_max"),
        F.count("diesel_a").alias("diesel_a_count")
    )


def normalize_geography(df, level):
    # All levels share one schema for rankings and trends.
    if level == "PROVINCE":
        df = df.withColumn("municipality", F.lit(None).cast("string"))
        df = df.withColumn("locality", F.lit(None).cast("string"))
    elif level == "MUNICIPALITY":
        df = df.withColumn("locality", F.lit(None).cast("string"))
    return df.withColumn("geographic_level", F.lit(level))


def cheapest_stations(df, group_columns, level):
    # Independently rank gasoline and diesel stations in each geographic area.
    common = ["data_date", "station_id", "brand", "address",
              "province", "municipality", "locality"]
    gasoline = (
        df.filter(F.col("gasoline_95_e5").isNotNull())
        .select(*common, F.lit("GASOLINE_95_E5").alias("fuel_type"),
                F.col("gasoline_95_e5").alias("price"))
    )
    diesel = (
        df.filter(F.col("diesel_a").isNotNull())
        .select(*common, F.lit("DIESEL_A").alias("fuel_type"),
                F.col("diesel_a").alias("price"))
    )
    combined = gasoline.unionByName(diesel)
    window = (
        Window.partitionBy(*group_columns, "fuel_type")
        .orderBy(F.col("price").asc(), F.col("station_id").asc())
    )
    ranked = (
        combined.withColumn("ranking", F.row_number().over(window))
        .filter(F.col("ranking") <= 5)
    )
    return normalize_geography(ranked, level).select(
        "data_date", "geographic_level", "province", "municipality",
        "locality", "fuel_type", "ranking", "station_id", "brand",
        "address", "price"
    )


def trend_input(df, level):
    return normalize_geography(df, level).select(
        "data_date", "geographic_level", "province", "municipality",
        "locality", "gasoline_95_e5_avg", "gasoline_95_e5_count",
        "diesel_a_avg", "diesel_a_count"
    )


def calculate_trends(df, processing_date):
    area = ["geographic_level", "province", "municipality", "locality"]
    # Whole days: avoids treating 7 rows as 7 consecutive calendar days.
    df = df.withColumn(
        "day_number", F.datediff(F.col("data_date"), F.lit("1970-01-01"))
    )
    history = Window.partitionBy(*area).orderBy("day_number")
    rolling = history.rangeBetween(-6, 0)

    df = df.withColumn("previous_date", F.lag("data_date").over(history))

    for prefix in ["gasoline_95_e5", "diesel_a"]:
        avg_col = f"{prefix}_avg"
        previous = F.lag(F.col(avg_col)).over(history)
        previous_day = F.when(
            F.datediff(F.col("data_date"), F.col("previous_date")) == 1,
            previous
        )
        df = df.withColumn(f"{prefix}_previous_day_avg", previous_day)
        df = df.withColumn(
            f"{prefix}_daily_change",
            F.col(avg_col) - F.col(f"{prefix}_previous_day_avg")
        )
        df = df.withColumn(
            f"{prefix}_daily_change_pct",
            F.when(
                F.col(f"{prefix}_previous_day_avg") > 0,
                100 * F.col(f"{prefix}_daily_change")
                / F.col(f"{prefix}_previous_day_avg")
            )
        )
        # Require 7 actual daily values, not just partial history.
        df = df.withColumn(
            f"{prefix}_rolling_7d_avg",
            F.when(
                F.count(F.col(avg_col)).over(rolling) == 7,
                F.avg(F.col(avg_col)).over(rolling)
            )
        )

    return df.filter(F.col("data_date") == F.lit(processing_date)).drop(
        "day_number", "previous_date"
    )


def write_gold(df, name, bucket_name, gold_prefix, protocol, year, month, day):
    path = (
        f"{protocol}://{bucket_name}/{gold_prefix}/{name}/"
        f"year={year}/month={month}/day={day}/"
    )
    df.write.mode("overwrite").parquet(path)
    print(f"Gold saved: {path}")


try:
    # --------------------------------------------------
    # 3. Configuration and date
    # --------------------------------------------------

    if is_glue:
        from awsglue.utils import getResolvedOptions

        required = ["S3_BUCKET", "SILVER_PREFIX", "GOLD_PREFIX"]
        if "--PROCESSING_DATE" in sys.argv:
            required.append("PROCESSING_DATE")
        args = getResolvedOptions(sys.argv, required)
        bucket_name = args["S3_BUCKET"]
        silver_prefix = args["SILVER_PREFIX"]
        gold_prefix = args["GOLD_PREFIX"]
        date_arg = args.get("PROCESSING_DATE")
        protocol = "s3"
    else:
        config = configparser.ConfigParser()
        config_path = (
            Path(__file__).resolve().parents[1]
            / "resources" / "application.conf"
        )
        if not config.read(config_path, encoding="utf-8"):
            raise FileNotFoundError(f"Config not found: {config_path}")

        bucket_name = os.getenv("S3_BUCKET", config["AWS"]["bucket"])
        silver_prefix = os.getenv("SILVER_PREFIX", config["S3"]["silver_prefix"])
        gold_prefix = os.getenv("GOLD_PREFIX", config["S3"]["gold_prefix"])
        parser = argparse.ArgumentParser(description="Create Gold datasets")
        parser.add_argument("--date", type=date.fromisoformat, default=None)
        date_arg = parser.parse_args().date
        protocol = "s3a"

    silver_prefix = silver_prefix.strip("/")
    gold_prefix = gold_prefix.strip("/")

    yesterday = (datetime.now(ZoneInfo("Europe/Madrid")) - timedelta(days=1)).date()
    processing_date = (
        date_arg if isinstance(date_arg, date)
        else date.fromisoformat(date_arg) if date_arg
        else yesterday
    )
    if processing_date > yesterday:
        raise ValueError("Processing date cannot be later than yesterday")

    year = processing_date.strftime("%Y")
    month = processing_date.strftime("%m")
    day = processing_date.strftime("%d")
    silver_path = (
        f"{protocol}://{bucket_name}/{silver_prefix}/"
        f"year={year}/month={month}/day={day}/"
    )
    print(f"Processing Gold date: {processing_date}")
    print(f"Reading Silver: {silver_path}")

    # --------------------------------------------------
    # 4. Read and validate Silver
    # --------------------------------------------------

    df_silver = spark.read.parquet(silver_path)
    date_check = df_silver.agg(
        F.count("*").alias("count"),
        F.min("data_date").alias("min_date"),
        F.max("data_date").alias("max_date")
    ).first()
    if (
        date_check["count"] == 0
        or date_check["min_date"] != processing_date
        or date_check["max_date"] != processing_date
    ):
        raise ValueError("Silver is empty or contains the wrong date")

    df_province = valid_area(df_silver, "province")
    df_municipality = valid_area(df_province, "municipality")
    df_locality = valid_area(df_municipality, "locality")

    # --------------------------------------------------
    # 5. Geographic aggregations (basic)
    # --------------------------------------------------

    province = calculate_metrics(df_province, ["data_date", "province"])
    municipality = calculate_metrics(
        df_municipality, ["data_date", "province", "municipality"]
    )
    locality = calculate_metrics(
        df_locality, ["data_date", "province", "municipality", "locality"]
    )

    for name, dataset in [
        ("province", province),
        ("municipality", municipality),
        ("locality", locality)
    ]:
        count = dataset.count()
        print(f"Gold {name} rows: {count}")
        if count == 0:
            raise ValueError(f"Gold {name} has no records")

    # --------------------------------------------------
    # 6. Cheapest stations rankings (intermediate)
    # --------------------------------------------------

    rankings = cheapest_stations(
        df_province, ["data_date", "province"], "PROVINCE"
    ).unionByName(
        cheapest_stations(
            df_municipality,
            ["data_date", "province", "municipality"],
            "MUNICIPALITY"
        )
    ).unionByName(
        cheapest_stations(
            df_locality,
            ["data_date", "province", "municipality", "locality"],
            "LOCALITY"
        )
    )
    ranking_count = rankings.count()
    print(f"Gold cheapest stations rows: {ranking_count}")
    if ranking_count == 0:
        raise ValueError("No valid prices available for rankings")

    # --------------------------------------------------
    # 7. Write daily aggregates and rankings
    # --------------------------------------------------

    write_gold(province, "daily-province-prices", bucket_name,
               gold_prefix, protocol, year, month, day)
    write_gold(municipality, "daily-municipality-prices", bucket_name,
               gold_prefix, protocol, year, month, day)
    write_gold(locality, "daily-locality-prices", bucket_name,
               gold_prefix, protocol, year, month, day)
    write_gold(rankings, "cheapest-stations", bucket_name,
               gold_prefix, protocol, year, month, day)

    # --------------------------------------------------
    # 8. Historical trends (advanced)
    # --------------------------------------------------

    # These three Gold roots now exist, even on the first execution.
    # Spark discovers year/month/day partitions and prunes past dates.
    earliest_date = processing_date - timedelta(days=6)
    historic_levels = []
    for folder, level in [
        ("daily-province-prices", "PROVINCE"),
        ("daily-municipality-prices", "MUNICIPALITY"),
        ("daily-locality-prices", "LOCALITY")
    ]:
        root = f"{protocol}://{bucket_name}/{gold_prefix}/{folder}/"
        historical = (
            spark.read.parquet(root)
            .filter(
                (F.col("data_date") >= F.lit(earliest_date))
                & (F.col("data_date") <= F.lit(processing_date))
            )
        )
        historic_levels.append(trend_input(historical, level))

    all_history = historic_levels[0]
    for level_df in historic_levels[1:]:
        all_history = all_history.unionByName(level_df)

    trends = calculate_trends(all_history, processing_date)
    trend_count = trends.count()
    print(f"Gold trend rows: {trend_count}")
    if trend_count == 0:
        raise ValueError("No historical trend records produced")

    write_gold(trends, "fuel-price-trends", bucket_name,
               gold_prefix, protocol, year, month, day)

    print("\nAll five Gold datasets saved successfully.")

finally:
    spark.stop()
