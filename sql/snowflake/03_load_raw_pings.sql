-- Week 1: Stage Upload and COPY INTO Raw Tables with GEOGRAPHY Construction
-- Run via SnowSQL from the repository root:
--   snowsql -f sql/snowflake/03_load_raw_pings.sql

USE WAREHOUSE GEOPULSE_WH;
USE DATABASE GEOPULSE_DB;
USE SCHEMA RAW;

-- 1. Upload local generated datasets to internal stage
PUT file://data/raw/mobile_pings.parquet @GEOPULSE_RAW_STAGE/pings/ AUTO_COMPRESS=FALSE OVERWRITE=TRUE;
PUT file://data/seeds/stores.csv @GEOPULSE_RAW_STAGE/seeds/ AUTO_COMPRESS=TRUE OVERWRITE=TRUE;

-- 2. Load raw GPS pings and materialize native GEOGRAPHY points
COPY INTO RAW.MOBILE_PINGS (DEVICE_ID, LAT, LONG, PING_TIMESTAMP, PING_GEOGRAPHY)
FROM (
    SELECT
        $1:DeviceID::VARCHAR,
        $1:Lat::FLOAT,
        $1:Long::FLOAT,
        TO_TIMESTAMP_NTZ($1:Timestamp::NUMBER / 1000000),
        TO_GEOGRAPHY(ST_MAKEPOINT($1:Long::FLOAT, $1:Lat::FLOAT))
    FROM @GEOPULSE_RAW_STAGE/pings/
)
FILE_FORMAT = (FORMAT_NAME = 'FF_PARQUET_PINGS')
ON_ERROR = 'ABORT_STATEMENT';

-- 3. Load store network and materialize store GEOGRAPHY points
COPY INTO RAW.STORES (
    STORE_ID, STORE_NAME, STREET_ADDRESS, NEIGHBORHOOD, STATUS,
    LATITUDE, LONGITUDE, OPENING_HOUR, CLOSING_HOUR, CATCHMENT_RADIUS_M, STORE_GEOGRAPHY
)
FROM (
    SELECT
        $1, $2, $3, $4, $5,
        $6::FLOAT, $7::FLOAT, $8::NUMBER, $9::NUMBER, $10::FLOAT,
        TO_GEOGRAPHY(ST_MAKEPOINT($7::FLOAT, $6::FLOAT))
    FROM @GEOPULSE_RAW_STAGE/seeds/stores.csv
)
FILE_FORMAT = (FORMAT_NAME = 'FF_CSV_STORES')
ON_ERROR = 'ABORT_STATEMENT';
