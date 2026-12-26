CREATE EXTERNAL TABLE IF NOT EXISTS fuel_price_intelligence.gold_daily_locality_prices (
    data_date DATE,
    province STRING,
    municipality STRING,
    locality STRING,

    gasoline_95_e5_avg DECIMAL(10,7),
    gasoline_95_e5_min DECIMAL(6,3),
    gasoline_95_e5_max DECIMAL(6,3),
    gasoline_95_e5_count BIGINT,

    diesel_a_avg DECIMAL(10,7),
    diesel_a_min DECIMAL(6,3),
    diesel_a_max DECIMAL(6,3),
    diesel_a_count BIGINT
)
PARTITIONED BY (
    year STRING,
    month STRING,
    day STRING
)
STORED AS PARQUET
LOCATION 's3://fuel-price-intelligence/gold/gas-stations/daily-locality-prices/'
TBLPROPERTIES ('classification' = 'parquet');
