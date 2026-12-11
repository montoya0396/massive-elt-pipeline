-- Account bootstrap for MARKET. Run this by hand in a Snowsight worksheet
-- as a user who can assume ACCOUNTADMIN. Run snowflake/ci_role.sql after it.
-- Do not commit a worksheet copy that has placeholders filled in.
--
-- Execution order:
--
-- 1. Add a payment method on the account. Put the account identifier in
--    SNOWFLAKE_ACCOUNT with no URL and no .snowflakecomputing.com suffix.
-- 2. Generate two PKCS#8 key pairs. This file takes the loader public key.
--    ci_role.sql takes the other one. The value is the base64 body only,
--    one line, with no PEM header or footer.
-- 3. In AWS, create the IAM role and attach the read-only policy shown in
--    section 3. Trust your own account for now. This account's Snowflake
--    IAM user and external ID do not exist until the integration does.
-- 4. Run this file from section 1 through section 5. The loader warehouse
--    is LOAD_WH and the loader user is LOADER_USER. Replace <bucket>,
--    <iam-role-arn>, and <public-key> before the statement that contains
--    them. Those three stay inside quotes.
-- 5. Run DESC INTEGRATION MARKET_LAKE. Put STORAGE_AWS_IAM_USER_ARN and
--    STORAGE_AWS_EXTERNAL_ID into the role trust policy. Use the values
--    from this account. Another account's user ARN and external ID will
--    not work here.
-- 6. LIST @MARKET.RAW.BRONZE_DAILY_BARS. A listing means the trust policy
--    matches this integration. Access denied means it does not. Sections 4
--    and 5 may run before this check. The stage does not call S3 until LIST
--    or COPY.
-- 7. Run snowflake/ci_role.sql. That file creates CI_WH, CI_READER, and
--    CI_USER. It does not grant CI_READER to the loader user, and it does
--    not grant LOADER to CI_USER.
--
-- The loader environment then uses SNOWFLAKE_USER=LOADER_USER,
-- SNOWFLAKE_WAREHOUSE=LOAD_WH, and SNOWFLAKE_ROLE=LOADER. CI uses
-- CI_USER, CI_WH, and CI_READER.
--
-- IF NOT EXISTS does not repair an object created while a placeholder was
-- still in it. Drop that object and run the statement again.

-- ---------------------------------------------------------------------------
-- 1. Loader warehouse and user
--
-- SYSADMIN creates the warehouse. SECURITYADMIN creates the user. The
-- grants in section 5 fail if either object is missing. IF NOT EXISTS does
-- not change a warehouse that already exists, so an existing warehouse keeps
-- its size and suspend settings. TYPE = SERVICE is key-pair login only.
-- IF NOT EXISTS does not change the type of a user that already exists.
-- The ALTER in section 5 sets the type, the defaults, and the public key.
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
-- 2. Database and RAW landing tables
--
-- dbt creates the tables in STAGING and MARTS on build. The schemas must
-- already exist: generate_schema_name returns those names as-is. The
-- session setting must run before DAILY_BARS is created so "T" and "t"
-- stay distinct.
-- ---------------------------------------------------------------------------

USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS MARKET;

CREATE SCHEMA IF NOT EXISTS MARKET.RAW;

-- dbt silver and gold (generate_schema_name returns these names as-is).
CREATE SCHEMA IF NOT EXISTS MARKET.STAGING;
CREATE SCHEMA IF NOT EXISTS MARKET.MARTS;

-- "T" and "t" collide when quoted identifiers ignore case.
ALTER SESSION SET QUOTED_IDENTIFIERS_IGNORE_CASE = FALSE;

-- No USE_LOGICAL_TYPE: the landed Parquet file has no logical types.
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
-- 3. Storage integration
--
-- Create the IAM role in AWS before this statement. Attach the policy below.
-- The extract writer is a different identity, so the policy has no write
-- actions. GetBucketLocation is its own statement: that call does not send
-- s3:prefix, so the ListBucket condition would deny it. ListBucket is allowed
-- on the prefix itself and on the keys under it.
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
-- After this statement, DESC INTEGRATION MARKET_LAKE. Put
-- STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID into the trust policy
-- below, then save that policy on the same IAM role. Until that is saved,
-- LIST and COPY fail because Snowflake cannot assume the role.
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
--
-- ACCOUNTADMIN grants the integration, then SYSADMIN creates the stage.
-- SYSADMIN cannot create a stage that uses an integration it cannot use.
-- The stage URL has to be inside STORAGE_ALLOWED_LOCATIONS. The stage is
-- not named DAILY_BARS, because that name would be confused with the table
-- stage @%DAILY_BARS.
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
-- 5. LOADER role and grants
--
-- SECURITYADMIN holds MANAGE GRANTS. USAGE on the warehouse lets a query
-- run and lets AUTO_RESUME wake it. This role is not granted OPERATE or
-- MODIFY. Schema USAGE is required before a table privilege applies.
-- STAGING and MARTS get CREATE TABLE and CREATE VIEW because dbt build
-- creates those models. RAW does not: this file owns the RAW tables, and
-- the loader only deletes, copies, updates, and merges them.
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

-- UPDATE is required because the loader sets trade_date after COPY.
-- DELETE is required because the load deletes that trade_date first.
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE MARKET.RAW.DAILY_BARS TO ROLE LOADER;

-- MERGE updates the existing date row. A closed day is an update, not a delete.
GRANT SELECT, INSERT, UPDATE ON TABLE MARKET.RAW.DAILY_BARS_LOADS TO ROLE LOADER;

GRANT ROLE LOADER TO USER LOADER_USER;

-- LOADER_USER is the pipeline user, not the account admin.
-- The public key is the base64 body only, without the PEM header or footer.
ALTER USER LOADER_USER SET
  TYPE = SERVICE
  DEFAULT_ROLE = LOADER
  DEFAULT_WAREHOUSE = LOAD_WH
  DEFAULT_SECONDARY_ROLES = ()
  RSA_PUBLIC_KEY = '<public-key>';

-- Next: LIST @MARKET.RAW.BRONZE_DAILY_BARS after the trust policy is saved,
-- then run snowflake/ci_role.sql with the other public key.
