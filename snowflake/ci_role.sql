-- Snowflake CI identity for GitHub Actions dbt unit tests and clone integration.
-- Run in Snowsight as ACCOUNTADMIN after snowflake/bootstrap.sql.
--
-- Re-bootstrap reminders:
-- 1. Key pair: separate from LOADER_USER. Extract single-line base64 public key:
--    openssl pkey -in secrets/ci_snowflake.p8 -pubout -outform DER | openssl base64 -A
-- 2. Worksheet: replace <public-key> on the final ALTER USER (keep placeholder in git).
-- 3. GitHub Actions (Settings -> Secrets and variables -> Actions):
--    - Vars: SNOWFLAKE_ACCOUNT (identifier only), SNOWFLAKE_USER=CI_USER,
--      SNOWFLAKE_WAREHOUSE=CI_WH, SNOWFLAKE_ROLE=CI_READER
--    - Secrets: SNOWFLAKE_CI_PRIVATE_KEY (full PEM file),
--      SNOWFLAKE_CI_PRIVATE_KEY_PASSPHRASE (empty if -nocrypt)
--    - Variable SNOWFLAKE_DATABASE is NOT set in GitHub. The integration job
--      computes a per-run clone name. The loader and dbt default to MARKET locally.
--    - Vars: S3_BUCKET, AWS_DEFAULT_REGION (the loader reads manifest and
--      parquet metadata from S3 with boto3).
--    - Secrets: AWS_CI_ACCESS_KEY_ID, AWS_CI_SECRET_ACCESS_KEY for a read-only
--      AWS IAM user. Until these vars and secrets are set, the integration job
--      fails fast with a named missing-variable message. The unit-test job is
--      unaffected.
--
-- IAM read-only policy for that CI user (GetBucketLocation is separate because
-- it sends no s3:prefix condition):
--
-- {
--   "Version": "2012-10-17",
--   "Statement": [
--     {
--       "Effect": "Allow",
--       "Action": [
--         "s3:GetObject"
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
-- 4. After merging, re-run this file in a worksheet. Grants and quota apply
--    only by re-running. CI never runs this SQL itself.
--
-- Note: uses CREATE IF NOT EXISTS + ALTER instead of CREATE OR REPLACE so
-- re-runs don't reset the resource monitor counter or drop the user's key.

USE ROLE ACCOUNTADMIN;

USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS CI_WH
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'CI dbt unit tests. X-Small. Suspends after 60 seconds idle.';

-- Warehouse-scoped monitor (5 credits/mo; suspends CI_WH at 100%, does not affect LOAD_WH).
-- Per-PR integration runs (clone + loader + dbt build) hold CI_WH longer than unit tests.
-- 5 X-Small credits/month = 5 hours.
USE ROLE ACCOUNTADMIN;

CREATE RESOURCE MONITOR IF NOT EXISTS CI_WH_MONITOR WITH
  CREDIT_QUOTA = 5
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 100 PERCENT DO SUSPEND;

-- Omit FREQUENCY and START_TIMESTAMP on ALTER so used credits aren't reset.
ALTER RESOURCE MONITOR CI_WH_MONITOR SET
  CREDIT_QUOTA = 5
  TRIGGERS ON 100 PERCENT DO SUSPEND;

ALTER WAREHOUSE CI_WH SET
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  RESOURCE_MONITOR = CI_WH_MONITOR
  COMMENT = 'CI dbt unit tests. X-Small. Suspends after 60 seconds idle.';

USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS CI_READER
  COMMENT = 'CI role for dbt unit tests and clone integration. SELECT on RAW/STAGING/MARTS; CREATE TABLE only in STAGING and MARTS for unit-test temp tables; USAGE on MARKET_LAKE, RAW stage, and RAW file format. CI_USER also holds SYSADMIN, assumed only by clone setup/cleanup steps.';

ALTER ROLE IF EXISTS CI_READER SET
  COMMENT = 'CI role for dbt unit tests and clone integration. SELECT on RAW/STAGING/MARTS; CREATE TABLE only in STAGING and MARTS for unit-test temp tables; USAGE on MARKET_LAKE, RAW stage, and RAW file format. CI_USER also holds SYSADMIN, assumed only by clone setup/cleanup steps.';

GRANT USAGE ON WAREHOUSE CI_WH TO ROLE CI_READER;

GRANT USAGE ON DATABASE MARKET TO ROLE CI_READER;
GRANT USAGE ON SCHEMA MARKET.RAW TO ROLE CI_READER;
GRANT USAGE ON SCHEMA MARKET.STAGING TO ROLE CI_READER;
GRANT USAGE ON SCHEMA MARKET.MARTS TO ROLE CI_READER;

-- Read-only on production tables (no RAW writes). Stage, file format, and
-- integration USAGE let the clone carry those objects so the loader can COPY.
GRANT SELECT ON ALL TABLES IN SCHEMA MARKET.RAW TO ROLE CI_READER;
GRANT SELECT ON FUTURE TABLES IN SCHEMA MARKET.RAW TO ROLE CI_READER;
GRANT SELECT ON ALL TABLES IN SCHEMA MARKET.STAGING TO ROLE CI_READER;
GRANT SELECT ON FUTURE TABLES IN SCHEMA MARKET.STAGING TO ROLE CI_READER;
GRANT SELECT ON ALL TABLES IN SCHEMA MARKET.MARTS TO ROLE CI_READER;
GRANT SELECT ON FUTURE TABLES IN SCHEMA MARKET.MARTS TO ROLE CI_READER;

-- dbt 1.12 unit tests create temp tables in STAGING/MARTS; Snowflake has no temp-only grant.
GRANT CREATE TABLE ON SCHEMA MARKET.STAGING TO ROLE CI_READER;
GRANT CREATE TABLE ON SCHEMA MARKET.MARTS TO ROLE CI_READER;

GRANT USAGE ON STAGE MARKET.RAW.BRONZE_DAILY_BARS TO ROLE CI_READER;
GRANT USAGE ON FILE FORMAT MARKET.RAW.DAILY_BARS_PARQUET TO ROLE CI_READER;

-- Integration USAGE is account-level; ACCOUNTADMIN grants it. SYSADMIN owns
-- MARKET from bootstrap.sql, so the integration job assumes SYSADMIN (granted
-- to CI_USER below) only to create the clone, grant CI_READER write access on
-- the clone RAW tables, and drop the clone. CI_READER itself stays read-only
-- on production MARKET.
USE ROLE ACCOUNTADMIN;

GRANT USAGE ON INTEGRATION MARKET_LAKE TO ROLE CI_READER;

USE ROLE SECURITYADMIN;

CREATE USER IF NOT EXISTS CI_USER
  TYPE = SERVICE
  COMMENT = 'CI dbt unit tests. Key-pair only. Separate key from the loader.';

GRANT ROLE CI_READER TO USER CI_USER;
-- Assumed only by the integration job's clone setup/cleanup steps, never by
-- dbt or the loader. SYSADMIN owns MARKET (bootstrap.sql), so it can clone
-- MARKET, grant write access on the clone, and drop the clone.
GRANT ROLE SYSADMIN TO USER CI_USER;

ALTER USER CI_USER SET
  TYPE = SERVICE
  DEFAULT_ROLE = CI_READER
  DEFAULT_WAREHOUSE = CI_WH
  DEFAULT_SECONDARY_ROLES = ()
  COMMENT = 'CI dbt unit tests. Key-pair only. Separate key from the loader.';

-- SHOW GRANTS TO ROLE omits future grants; check both.
SHOW GRANTS TO ROLE CI_READER;
SHOW FUTURE GRANTS TO ROLE CI_READER;
SHOW GRANTS TO USER CI_USER;

-- Worksheet only: substitute single-line base64 public key; keep placeholder in git.
ALTER USER CI_USER SET RSA_PUBLIC_KEY = '<public-key>';

-- Optional smoke check (run as CI_USER via key-pair client, not ACCOUNTADMIN):
-- - SELECT COUNT(*) succeeds
-- - CREATE TABLE in RAW, INSERT into RAW fail
-- - LIST on the production stage succeeds (USAGE for clone COPY)
-- - CREATE/DROP TEMPORARY TABLE in STAGING succeeds
/*
ALTER SESSION SET QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE;

SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE();

SELECT COUNT(*) FROM MARKET.RAW.DAILY_BARS;

CREATE TABLE MARKET.RAW.CI_READER_SHOULD_FAIL (ID NUMBER);

CREATE OR REPLACE TEMPORARY TABLE MARKET.STAGING.CI_READER_TEMP_OK (ID NUMBER);
DROP TABLE IF EXISTS MARKET.STAGING.CI_READER_TEMP_OK;

BEGIN;
INSERT INTO MARKET.RAW.DAILY_BARS ("T", extracted_at)
VALUES ('CI_READER_SHOULD_FAIL', '1970-01-01 00:00:00'::TIMESTAMP_NTZ);
ROLLBACK;

LIST @MARKET.RAW.BRONZE_DAILY_BARS;
*/
