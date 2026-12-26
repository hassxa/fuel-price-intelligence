
CREATE EXTERNAL TABLE IF NOT EXISTS fuel_price_intelligence.gold_fuel_price_trends (
    data_date DATE,
    geographic_level STRING,
    province STRING,
    municipality STRING,
    locality STRING,

    gasoline_95_e5_avg DECIMAL(10,7),
    gasoline_95_e5_count BIGINT,
    diesel_a_avg DECIMAL(10,7),
    diesel_a_count BIGINT,

    gasoline_95_e5_previous_day_avg DECIMAL(10,7),
    gasoline_95_e5_daily_change DECIMAL(11,7),
    gasoline_95_e5_daily_change_pct DECIMAL(38,18),
    gasoline_95_e5_rolling_7d_avg DECIMAL(14,11),

    diesel_a_previous_day_avg DECIMAL(10,7),
    diesel_a_daily_change DECIMAL(11,7),
    diesel_a_daily_change_pct DECIMAL(38,18),
    diesel_a_rolling_7d_avg DECIMAL(14,11)
)
PARTITIONED BY (
    year STRING,
    month STRING,
    day STRING
)
STORED AS PARQUET
LOCATION 's3://fuel-price-intelligence/gold/gas-stations/fuel-price-trends/'
TBLPROPERTIES ('classification' = 'parquet');
