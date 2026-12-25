import os
import sys
import argparse
import configparser
from pathlib import Path
from datetime import datetime, timedelta, date
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# --------------------------------------------------
# 1. Environment and Spark session
# --------------------------------------------------

is_glue = "--JOB_NAME" in sys.argv

if is_glue:
    # AWS Glue provides Spark and IAM credentials
    spark = (
        SparkSession.builder
        .appName("FuelPriceSilver")
        .getOrCreate()
    )

else:
    # Local Windows environment
    spark = (
        SparkSession.builder
        .appName("FuelPriceSilver")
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

    processing_date_arg = None

    if is_glue:
        from awsglue.utils import getResolvedOptions

        required_args = [
            "S3_BUCKET",
            "BRONZE_PREFIX",
            "SILVER_PREFIX"
        ]

        if "--PROCESSING_DATE" in sys.argv:
            required_args.append("PROCESSING_DATE")

        args = getResolvedOptions(
            sys.argv,
            required_args
        )

        bucket_name = args["S3_BUCKET"]
        bronze_prefix = args["BRONZE_PREFIX"]
        silver_prefix = args["SILVER_PREFIX"]

        processing_date_arg = args.get("PROCESSING_DATE")

        protocol = "s3"

    else:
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

        bucket_name = os.getenv(
            "S3_BUCKET",
            config["AWS"]["bucket"]
        )

        bronze_prefix = os.getenv(
            "BRONZE_PREFIX",
            config["S3"]["bronze_prefix"]
        )

        silver_prefix = os.getenv(
            "SILVER_PREFIX",
            config["S3"]["silver_prefix"]
        )

        parser = argparse.ArgumentParser(
            description="Process Bronze data into Silver"
        )

        parser.add_argument(
            "--date",
            type=date.fromisoformat,
            default=None,
            help="Processing date in YYYY-MM-DD format"
        )

        local_args = parser.parse_args()
        processing_date_arg = local_args.date

        protocol = "s3a"

    bronze_prefix = bronze_prefix.strip("/")
    silver_prefix = silver_prefix.strip("/")

    # --------------------------------------------------
    # 3. Determine processing date
    # --------------------------------------------------

    yesterday = (
        datetime.now(ZoneInfo("Europe/Madrid"))
        - timedelta(days=1)
    ).date()

    if processing_date_arg is None:
        processing_date = yesterday

    elif isinstance(processing_date_arg, date):
        processing_date = processing_date_arg

    else:
        processing_date = date.fromisoformat(
            processing_date_arg
        )

    if processing_date > yesterday:
        raise ValueError(
            "Processing date cannot be later than yesterday"
        )

    year = processing_date.strftime("%Y")
    month = processing_date.strftime("%m")
    day = processing_date.strftime("%d")

    print(f"Processing Silver date: {processing_date}")

    # --------------------------------------------------
    # 4. Read Bronze JSON
    # --------------------------------------------------

    filename = (
        f"prices_{processing_date.strftime('%Y%m%d')}.json"
    )

    bronze_path = (
        f"{protocol}://{bucket_name}/{bronze_prefix}/"
        f"year={year}/month={month}/day={day}/{filename}"
    )

    print(f"Reading Bronze: {bronze_path}")

    df_raw = (
        spark.read
        .option("multiLine", True)
        .json(bronze_path)
    )

    df_stations = df_raw.select(
        F.col("Fecha"),
        F.explode("ListaEESSPrecio").alias("station")
    )

    # --------------------------------------------------
    # 5. Select and rename columns
    # --------------------------------------------------

    df = df_stations.select(
        F.col("Fecha").alias("data_date"),

        F.col("station.IDEESS").alias("station_id"),
        F.col("station.`Rótulo`").alias("brand"),

        F.col("station.`Dirección`").alias("address"),
        F.col("station.Municipio").alias("municipality"),
        F.col("station.Provincia").alias("province"),
        F.col("station.Localidad").alias("locality"),
        F.col("station.`C.P.`").alias("postal_code"),
        F.col("station.Latitud").alias("latitude"),
        F.col("station.`Longitud (WGS84)`").alias("longitude"),

        F.col("station.Horario").alias("opening_hours"),
        F.col("station.`Tipo Venta`").alias("sale_type"),

        F.col("station.`Precio Gasolina 95 E5`").alias("gasoline_95_e5"),
        F.col("station.`Precio Gasolina 95 E5 Premium`").alias("gasoline_95_e5_premium"),
        F.col("station.`Precio Gasolina 95 E10`").alias("gasoline_95_e10"),
        F.col("station.`Precio Gasolina 95 E25`").alias("gasoline_95_e25"),
        F.col("station.`Precio Gasolina 95 E85`").alias("gasoline_95_e85"),
        F.col("station.`Precio Gasolina 98 E5`").alias("gasoline_98_e5"),
        F.col("station.`Precio Gasolina 98 E10`").alias("gasoline_98_e10"),

        F.col("station.`Precio Gasoleo A`").alias("diesel_a"),
        F.col("station.`Precio Gasoleo B`").alias("diesel_b"),
        F.col("station.`Precio Gasoleo Premium`").alias("diesel_premium"),

        F.col("station.`Precio Gases licuados del petróleo`").alias("lpg"),
        F.col("station.`Precio Gas Natural Comprimido`").alias("cng"),
        F.col("station.`Precio Gas Natural Licuado`").alias("lng"),
        F.col("station.`Precio Biogas Natural Comprimido`").alias("bio_cng"),
        F.col("station.`Precio Biogas Natural Licuado`").alias("bio_lng"),
        F.col("station.`Precio Biodiesel`").alias("biodiesel"),
        F.col("station.`Precio Bioetanol`").alias("bioethanol"),
        F.col("station.`Precio Diésel Renovable`").alias("renewable_diesel"),
        F.col("station.`Precio Gasolina Renovable`").alias("renewable_gasoline"),
        F.col("station.`Precio Adblue`").alias("adblue"),
        F.col("station.`Precio Hidrogeno`").alias("hydrogen"),
        F.col("station.`Precio Amoniaco`").alias("ammonia"),
        F.col("station.`Precio Metanol`").alias("methanol")
    )

    # --------------------------------------------------
    # 6. Normalize text columns
    # --------------------------------------------------

    text_columns = [
        "station_id",
        "brand",
        "address",
        "municipality",
        "province",
        "locality",
        "postal_code",
        "opening_hours",
        "sale_type"
    ]

    for column_name in text_columns:

        cleaned_value = F.trim(
            F.regexp_replace(
                F.col(column_name),
                r"[\s\u00A0]+",
                " "
            )
        )

        df = df.withColumn(
            column_name,
            F.when(
                cleaned_value == "",
                F.lit(None)
            ).otherwise(cleaned_value)
        )

    # Standardize geographic fields to uppercase for consistent grouping
    geographic_columns = ["province", "municipality", "locality"]

    for column_name in geographic_columns:
        df = df.withColumn(
            column_name,
            F.upper(F.col(column_name))
        )

    print("Text columns normalized successfully")

    # --------------------------------------------------
    # 7. Convert data types
    # --------------------------------------------------

    df = df.withColumn(
        "data_date",
        F.try_to_timestamp(
            F.col("data_date"),
            F.lit("dd/MM/yyyy H:mm:ss")
        ).cast("date")
    )

    # Convert coordinates
    for column_name in ["latitude", "longitude"]:

        df = df.withColumn(
            column_name,
            F.expr(
                f"try_cast("
                f"replace(trim(`{column_name}`), ',', '.') "
                f"as double)"
            )
        )

    fuel_columns = [
        "gasoline_95_e5",
        "gasoline_95_e5_premium",
        "gasoline_95_e10",
        "gasoline_95_e25",
        "gasoline_95_e85",
        "gasoline_98_e5",
        "gasoline_98_e10",
        "diesel_a",
        "diesel_b",
        "diesel_premium",
        "lpg",
        "cng",
        "lng",
        "bio_cng",
        "bio_lng",
        "biodiesel",
        "bioethanol",
        "renewable_diesel",
        "renewable_gasoline",
        "adblue",
        "hydrogen",
        "ammonia",
        "methanol"
    ]

    # Convert fuel prices
    for column_name in fuel_columns:

        df = df.withColumn(
            column_name,
            F.expr(
                f"try_cast("
                f"replace(trim(`{column_name}`), ',', '.') "
                f"as decimal(6,3))"
            )
        )

    # --------------------------------------------------
    # 8. Clean invalid data
    # --------------------------------------------------

    # Invalid fuel prices become null
    for column_name in fuel_columns:

        df = df.withColumn(
            column_name,
            F.when(
                F.col(column_name) > 0,
                F.col(column_name)
            )
        )

    # Invalid coordinates become null
    df = (
        df
        .withColumn(
            "latitude",
            F.when(
                F.col("latitude").between(-90, 90),
                F.col("latitude")
            )
        )
        .withColumn(
            "longitude",
            F.when(
                F.col("longitude").between(-180, 180),
                F.col("longitude")
            )
        )
    )

    # Remove invalid and duplicate stations
    df_silver = (
        df
        .filter(F.col("data_date").isNotNull())
        .filter(F.col("station_id").isNotNull())
        .dropDuplicates(["data_date", "station_id"])
    )

    # --------------------------------------------------
    # 9. Validate Silver
    # --------------------------------------------------

    bronze_count = df_stations.count()
    silver_count = df_silver.count()

    quality = df_silver.agg(
        F.sum(
            F.when(
                F.col("gasoline_95_e5").isNull(),
                1
            ).otherwise(0)
        ).alias("missing_gasoline_95"),

        F.sum(
            F.when(
                F.col("diesel_a").isNull(),
                1
            ).otherwise(0)
        ).alias("missing_diesel_a"),

        F.sum(
            F.when(
                F.col("latitude").isNull()
                | F.col("longitude").isNull(),
                1
            ).otherwise(0)
        ).alias("missing_coordinates"),

        F.min("data_date").alias("min_date"),
        F.max("data_date").alias("max_date")
    ).first()

    print("\n--- SILVER VALIDATION ---")
    print(f"Bronze stations: {bronze_count}")
    print(f"Silver stations: {silver_count}")

    print(
        f"Discarded or duplicate stations: "
        f"{bronze_count - silver_count}"
    )

    print(
        f"Missing gasoline 95 prices: "
        f"{quality['missing_gasoline_95']}"
    )

    print(
        f"Missing diesel A prices: "
        f"{quality['missing_diesel_a']}"
    )

    print(
        f"Missing coordinates: "
        f"{quality['missing_coordinates']}"
    )

    # Validate that all records belong to the requested date
    if (
        silver_count == 0
        or quality["min_date"] != processing_date
        or quality["max_date"] != processing_date
    ):
        raise ValueError(
            f"Unexpected data date. Expected: {processing_date}"
        )

    # --------------------------------------------------
    # 10. Write Silver Parquet to S3
    # --------------------------------------------------

    output_path = (
        f"{protocol}://{bucket_name}/{silver_prefix}/"
        f"year={year}/month={month}/day={day}/"
    )

    (
        df_silver.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"Silver saved successfully: {output_path}")

finally:
    spark.stop()
