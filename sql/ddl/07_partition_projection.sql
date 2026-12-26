-- ============================================================
-- FUEL PRICE INTELLIGENCE
-- Athena Partition Projection Configuration
-- ============================================================
--
-- Purpose:
-- Enable automatic partition discovery for Silver and Gold.
--
-- Partition structure:
-- year=YYYY/month=MM/day=DD/
--
-- Partition Projection eliminates the need to execute
-- MSCK REPAIR TABLE after daily pipeline executions.
--
-- Execute after creating the six Athena tables.
-- ============================================================


-- ------------------------------------------------------------
-- 1. SILVER - Gas Stations
-- ------------------------------------------------------------

ALTER TABLE fuel_price_intelligence.silver_gas_stations
SET TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.year.type' = 'integer',
    'projection.year.range' = '2026,2035',
    'projection.month.type' = 'integer',
    'projection.month.range' = '1,12',
    'projection.month.digits' = '2',
    'projection.day.type' = 'integer',
    'projection.day.range' = '1,31',
    'projection.day.digits' = '2',
    'storage.location.template' =
    's3://fuel-price-intelligence/silver/gas-stations/year=${year}/month=${month}/day=${day}/'
);


-- ------------------------------------------------------------
-- 2. GOLD - Daily Province Prices
-- ------------------------------------------------------------

ALTER TABLE fuel_price_intelligence.gold_daily_province_prices
SET TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.year.type' = 'integer',
    'projection.year.range' = '2026,2035',
    'projection.month.type' = 'integer',
    'projection.month.range' = '1,12',
    'projection.month.digits' = '2',
    'projection.day.type' = 'integer',
    'projection.day.range' = '1,31',
    'projection.day.digits' = '2',
    'storage.location.template' =
    's3://fuel-price-intelligence/gold/gas-stations/daily-province-prices/year=${year}/month=${month}/day=${day}/'
);


-- ------------------------------------------------------------
-- 3. GOLD - Daily Municipality Prices
-- ------------------------------------------------------------

ALTER TABLE fuel_price_intelligence.gold_daily_municipality_prices
SET TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.year.type' = 'integer',
    'projection.year.range' = '2026,2035',
    'projection.month.type' = 'integer',
    'projection.month.range' = '1,12',
    'projection.day.type' = 'integer',
    'projection.day.range' = '1,31',
    'projection.month.digits' = '2',
    'projection.day.digits' = '2',
    'storage.location.template' =
    's3://fuel-price-intelligence/gold/gas-stations/daily-municipality-prices/year=${year}/month=${month}/day=${day}/'
);


-- ------------------------------------------------------------
-- 4. GOLD - Daily Locality Prices
-- ------------------------------------------------------------

ALTER TABLE fuel_price_intelligence.gold_daily_locality_prices
SET TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.year.type' = 'integer',
    'projection.year.range' = '2026,2035',
    'projection.month.type' = 'integer',
    'projection.month.range' = '1,12',
    'projection.month.digits' = '2',
    'projection.day.type' = 'integer',
    'projection.day.range' = '1,31',
    'projection.day.digits' = '2',
    'storage.location.template' =
    's3://fuel-price-intelligence/gold/gas-stations/daily-locality-prices/year=${year}/month=${month}/day=${day}/'
);


-- ------------------------------------------------------------
-- 5. GOLD - Cheapest Stations
-- ------------------------------------------------------------

ALTER TABLE fuel_price_intelligence.gold_cheapest_stations
SET TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.year.type' = 'integer',
    'projection.year.range' = '2026,2035',
    'projection.month.type' = 'integer',
    'projection.month.range' = '1,12',
    'projection.month.digits' = '2',
    'projection.day.type' = 'integer',
    'projection.day.range' = '1,31',
    'projection.day.digits' = '2',
    'storage.location.template' =
    's3://fuel-price-intelligence/gold/gas-stations/cheapest-stations/year=${year}/month=${month}/day=${day}/'
);


-- ------------------------------------------------------------
-- 6. GOLD - Fuel Price Trends
-- ------------------------------------------------------------

ALTER TABLE fuel_price_intelligence.gold_fuel_price_trends
SET TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.year.type' = 'integer',
    'projection.year.range' = '2026,2035',
    'projection.month.type' = 'integer',
    'projection.month.range' = '1,12',
    'projection.month.digits' = '2',
    'projection.day.type' = 'integer',
    'projection.day.range' = '1,31',
    'projection.month.digits' = '2',
    'projection.day.digits' = '2',
    'storage.location.template' =
    's3://fuel-price-intelligence/gold/gas-stations/fuel-price-trends/year=${year}/month=${month}/day=${day}/'
);
