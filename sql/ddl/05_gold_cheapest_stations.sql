
CREATE EXTERNAL TABLE IF NOT EXISTS fuel_price_intelligence.gold_cheapest_stations (
    data_date DATE,
    geographic_level STRING,
    province STRING,
    municipality STRING,
    locality STRING,
    fuel_type STRING,
    ranking INT,
    station_id STRING,
    brand STRING,
    address STRING,
    price DECIMAL(6,3)
)
PARTITIONED BY (
    year STRING,
    month STRING,
    day STRING
)
STORED AS PARQUET
LOCATION 's3://fuel-price-intelligence/gold/gas-stations/cheapest-stations/'
TBLPROPERTIES ('classification' = 'parquet');
