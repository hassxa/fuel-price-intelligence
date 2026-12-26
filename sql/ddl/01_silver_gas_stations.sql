CREATE EXTERNAL TABLE IF NOT EXISTS fuel_price_intelligence.silver_gas_stations (
    data_date DATE,
    station_id STRING,
    brand STRING,
    address STRING,
    municipality STRING,
    province STRING,
    locality STRING,
    postal_code STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    opening_hours STRING,
    sale_type STRING,

    gasoline_95_e5 DECIMAL(6,3),
    gasoline_95_e5_premium DECIMAL(6,3),
    gasoline_95_e10 DECIMAL(6,3),
    gasoline_95_e25 DECIMAL(6,3),
    gasoline_95_e85 DECIMAL(6,3),
    gasoline_98_e5 DECIMAL(6,3),
    gasoline_98_e10 DECIMAL(6,3),

    diesel_a DECIMAL(6,3),
    diesel_b DECIMAL(6,3),
    diesel_premium DECIMAL(6,3),

    lpg DECIMAL(6,3),
    cng DECIMAL(6,3),
    lng DECIMAL(6,3),
    bio_cng DECIMAL(6,3),
    bio_lng DECIMAL(6,3),
    biodiesel DECIMAL(6,3),
    bioethanol DECIMAL(6,3),
    renewable_diesel DECIMAL(6,3),
    renewable_gasoline DECIMAL(6,3),
    adblue DECIMAL(6,3),
    hydrogen DECIMAL(6,3),
    ammonia DECIMAL(6,3),
    methanol DECIMAL(6,3)
)
PARTITIONED BY (
    year STRING,
    month STRING,
    day STRING
)
STORED AS PARQUET
LOCATION 's3://fuel-price-intelligence/silver/gas-stations/'
TBLPROPERTIES ('classification' = 'parquet');
