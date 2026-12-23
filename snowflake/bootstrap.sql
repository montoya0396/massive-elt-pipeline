-- Snowflake bootstrap for MARKET. Run in Snowsight as ACCOUNTADMIN, then run
-- snowflake/ci_role.sql.
--
-- Re-bootstrap sequence:
-- 1. Account: set SNOWFLAKE_ACCOUNT to the account identifier (no URL/suffix).
-- 2. Keys: generate two PKCS#8 key pairs (loader and CI). Public key value is
--    the single-line base64 body (no PEM header/footer).
-- 3. AWS IAM: create the role with the read-only S3 policy in section 3 and a
--    temporary self-trust policy.
-- 4. Snowflake: replace <public-key> (and bucket/role ARN if changed) and run
--    sections 1-5.
-- 5. AWS trust: run `DESC INTEGRATION MARKET_LAKE` and update the IAM role
--    trust policy with STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID.
-- 6. Verify: `LIST @MARKET.RAW.BRONZE_DAILY_BARS;`
-- 7. CI: run snowflake/ci_role.sql with the second public key.
--
-- Loader env: SNOWFLAKE_USER=LOADER_USER, SNOWFLAKE_WAREHOUSE=LOAD_WH,
-- SNOWFLAKE_ROLE=LOADER.
-- Note: IF NOT EXISTS does not overwrite an object created with a placeholder;
-- drop and recreate if needed.

-- ---------------------------------------------------------------------------
-- 1. Warehouse and service user
-- ---------------------------------------------------------------------------

USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS LOAD_WH
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'Loader and dbt build. X-Small. Suspends after 60 seconds idle.';

USE ROLE SECURITYADMIN;

CREATE USER IF NOT EXISTS LOADER_USER
  TYPE = SERVICE
  DEFAULT_SECONDARY_ROLES = ()
  COMMENT = 'Loader and local dbt. Key-pair only. Separate key from CI_USER.';

-- ---------------------------------------------------------------------------
-- 2. Database, schemas, and RAW tables
-- ---------------------------------------------------------------------------

USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS MARKET;

CREATE SCHEMA IF NOT EXISTS MARKET.RAW;
-- dbt generate_schema_name uses STAGING and MARTS verbatim.
CREATE SCHEMA IF NOT EXISTS MARKET.STAGING;
CREATE SCHEMA IF NOT EXISTS MARKET.MARTS;

-- Required before creating DAILY_BARS so quoted "T" and "t" stay distinct.
ALTER SESSION SET QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE;

-- Omit USE_LOGICAL_TYPE; landed Parquet files have no logical types.
CREATE FILE FORMAT IF NOT EXISTS MARKET.RAW.DAILY_BARS_PARQUET
  TYPE = PARQUET;

CREATE TABLE IF NOT EXISTS MARKET.RAW.DAILY_BARS (
  "T" VARCHAR,
  "o" FLOAT,
  "h" FLOAT,
  "l" FLOAT,
  "c" FLOAT,
  "v" FLOAT,
  "vw" FLOAT,
  "t" NUMBER,
  "n" NUMBER,
  trade_date DATE COMMENT 'Nullable because COPY with MATCH_BY_COLUMN_NAME inserts it as null, and the loader sets it in the next statement of the same transaction. A NOT NULL constraint would reject the COPY.',
  extracted_at TIMESTAMP_NTZ NOT NULL COMMENT 'The Parquet object''s S3 last-modified time in UTC (METADATA$FILE_LAST_MODIFIED), not the manifest clock.'
)
COMMENT = 'Vendor names are quoted for a case-sensitive match of T vs t. Unquoted Snowflake names fold to uppercase.';

CREATE TABLE IF NOT EXISTS MARKET.RAW.DAILY_BARS_LOADS (
  trade_date DATE NOT NULL COMMENT 'Informational primary key. Snowflake does not enforce it.',
  row_count NUMBER NOT NULL,
  extracted_at TIMESTAMP_NTZ NOT NULL COMMENT 'The manifest clock, UTC, which is a different value from DAILY_BARS.extracted_at.',
  request_id VARCHAR COMMENT 'Nullable because the API sometimes omits it.',
  api_status VARCHAR NOT NULL,
  loaded_at TIMESTAMP_NTZ NOT NULL,
  PRIMARY KEY (trade_date)
)
COMMENT = 'One row per loaded date, including closed days with row_count 0, so a closed session is distinct from a date that was never loaded.';

-- ---------------------------------------------------------------------------
-- 3. Storage integration + AWS IAM reference
--
-- IAM read-only policy (GetBucketLocation is separate because it sends no
-- s3:prefix condition):
--
-- {
--   "Version": "2012-10-17",
--   "Statement": [
--     {
--       "Effect": "Allow",
--       "Action": [
--         "s3:GetObject",
--         "s3:GetObjectVersion"
--       ],
--       "Resource": "arn:aws:s3:::<bucket>/bronze/daily_bars/*"
--     },
--     {
--       "Effect": "Allow",
--       "Action": [
--         "s3:ListBucket"
--       ],
--       "Resource": "arn:aws:s3:::<bucket>",
--       "Condition": {
--         "StringLike": {
--           "s3:prefix": [
--             "bronze/daily_bars/",
--             "bronze/daily_bars/*"
--           ]
--         }
--       }
--     },
--     {
--       "Effect": "Allow",
--       "Action": [
--         "s3:GetBucketLocation"
--       ],
--       "Resource": "arn:aws:s3:::<bucket>"
--     }
--   ]
-- }
--
-- IAM trust policy (populate from `DESC INTEGRATION MARKET_LAKE`):
--
-- {
--   "Version": "2012-10-17",
--   "Statement": [
--     {
--       "Effect": "Allow",
--       "Principal": {
--         "AWS": "<storage-aws-iam-user-arn>"
--       },
--       "Action": "sts:AssumeRole",
--       "Condition": {
--         "StringEquals": {
--           "sts:ExternalId": "<storage-aws-external-id>"
--         }
--       }
--     }
--   ]
-- }
-- ---------------------------------------------------------------------------

USE ROLE ACCOUNTADMIN;

CREATE STORAGE INTEGRATION IF NOT EXISTS MARKET_LAKE
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::905367995738:role/snowflake_role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://data-project-massive-api/bronze/daily_bars/');

-- ---------------------------------------------------------------------------
-- 4. External stage
-- ---------------------------------------------------------------------------

USE ROLE ACCOUNTADMIN;

GRANT USAGE ON INTEGRATION MARKET_LAKE TO ROLE SYSADMIN;

USE ROLE SYSADMIN;

CREATE STAGE IF NOT EXISTS MARKET.RAW.BRONZE_DAILY_BARS
  URL = 's3://data-project-massive-api/bronze/daily_bars/'
  STORAGE_INTEGRATION = MARKET_LAKE
  FILE_FORMAT = MARKET.RAW.DAILY_BARS_PARQUET
  COMMENT = 'Not named DAILY_BARS, because that name would be confused with the table stage @%DAILY_BARS.';

-- ---------------------------------------------------------------------------
-- 5. LOADER role, grants, and key assignment
-- ---------------------------------------------------------------------------

USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS LOADER;

GRANT USAGE ON WAREHOUSE LOAD_WH TO ROLE LOADER;

GRANT USAGE ON DATABASE MARKET TO ROLE LOADER;
GRANT USAGE ON SCHEMA MARKET.RAW TO ROLE LOADER;
GRANT USAGE ON SCHEMA MARKET.STAGING TO ROLE LOADER;
GRANT USAGE ON SCHEMA MARKET.MARTS TO ROLE LOADER;
GRANT CREATE TABLE, CREATE VIEW ON SCHEMA MARKET.STAGING TO ROLE LOADER;
GRANT CREATE TABLE, CREATE VIEW ON SCHEMA MARKET.MARTS TO ROLE LOADER;
GRANT USAGE ON STAGE MARKET.RAW.BRONZE_DAILY_BARS TO ROLE LOADER;
GRANT USAGE ON FILE FORMAT MARKET.RAW.DAILY_BARS_PARQUET TO ROLE LOADER;

-- DELETE + UPDATE required for idempotent reload and post-COPY trade_date update.
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE MARKET.RAW.DAILY_BARS TO ROLE LOADER;
GRANT SELECT, INSERT, UPDATE ON TABLE MARKET.RAW.DAILY_BARS_LOADS TO ROLE LOADER;

GRANT ROLE LOADER TO USER LOADER_USER;

-- Worksheet only: substitute single-line base64 public key; keep placeholder in git.
ALTER USER LOADER_USER SET
  TYPE = SERVICE
  DEFAULT_ROLE = LOADER
  DEFAULT_WAREHOUSE = LOAD_WH
  DEFAULT_SECONDARY_ROLES = ()
  RSA_PUBLIC_KEY = '<public-key>';
