-- Silver: this run's days of bronze.ads_<platform>_YYYYMMDD -> MERGE into one table, like
-- pd.concat([df_meta, df_tiktok, df_google]) but only for the days the DAG just loaded.
-- The DAG fills in (run_filters in ads_combined_ingest_transform.py):
--   {project}    : our BigQuery project (GCP_PROJECT_ID in .env)
--   {bronze_days}: _TABLE_SUFFIX BETWEEN 'meta_20261213' AND 'meta_20261219' OR ... (only these tables are read)
--   {run_days}   : (platform = 'meta' AND report_date BETWEEN '2026-12-13' AND '2026-12-19') OR ...
--                  (inside a BETWEEN over every platform's days, so only those partitions are read)
--   {since} / {until}: first / last day over every platform
-- Each run reads and writes ~7 days, however long the history grows.
-- Key (KHOA) = report_date, platform, ad_id, country_code.

-- 1. This run's days from bronze, with the assignment's column names
CREATE TEMP TABLE new_rows AS
SELECT
    report_date,
    platform,
    account_id,
    account_name,
    campaign_id,
    campaign_name,
    adset_id,
    adset_name,
    ad_id,
    ad_name,
    country_code,
    ROUND(spend, 2)          AS spend_usd,
    impressions,
    clicks,
    install                  AS installs,
    purchase                 AS purchases,
    ROUND(purchase_value, 2) AS purchase_value_usd,
    extracted_at
FROM `{project}.bronze.ads_*`      -- ads_meta_*, ads_tiktok_*, ads_google_*
WHERE {bronze_days};

-- 2. Duplicated keys must be 0, like df.duplicated(KHOA).sum() == 0 (MERGE also needs 1 row per key)
ASSERT (
    SELECT COUNT(*) - COUNT(DISTINCT FORMAT('%t|%s|%s|%s', report_date, platform, ad_id, country_code))
    FROM new_rows
) = 0 AS 'silver.ads_stag_unified: duplicated keys (report_date, platform, ad_id, country_code) in bronze';

-- 3. First run only: an empty table with new_rows' columns
CREATE TABLE IF NOT EXISTS `{project}.silver.ads_stag_unified`
PARTITION BY report_date
CLUSTER BY platform, campaign_id
AS SELECT * FROM new_rows WHERE FALSE;

-- 4. MERGE: same key -> update the numbers, new key -> insert,
--    key of these days no longer in bronze -> delete (other days are not touched)
MERGE `{project}.silver.ads_stag_unified` t
USING new_rows s
ON  t.report_date = s.report_date
AND t.platform = s.platform
AND t.ad_id = s.ad_id
AND t.country_code = s.country_code
AND t.report_date BETWEEN '{since}' AND '{until}'        -- read only these days' partitions
WHEN MATCHED THEN UPDATE SET
    account_id = s.account_id,
    account_name = s.account_name,
    campaign_id = s.campaign_id,
    campaign_name = s.campaign_name,
    adset_id = s.adset_id,
    adset_name = s.adset_name,
    ad_name = s.ad_name,
    spend_usd = s.spend_usd,
    impressions = s.impressions,
    clicks = s.clicks,
    installs = s.installs,
    purchases = s.purchases,
    purchase_value_usd = s.purchase_value_usd,
    extracted_at = s.extracted_at
WHEN NOT MATCHED BY TARGET THEN
    INSERT ROW
WHEN NOT MATCHED BY SOURCE AND {run_days} THEN
    DELETE;

-- 5. Check: silver's rows for these days = bronze's rows for these days
ASSERT (SELECT COUNT(*) FROM `{project}.silver.ads_stag_unified` WHERE {run_days})
     = (SELECT COUNT(*) FROM new_rows)
  AS 'silver.ads_stag_unified: rows of this run differ from bronze after MERGE';

-- 6. Result for the DAG log and the Discord message: this run's days, per platform
SELECT
    platform,
    COUNT(*) AS rows_,
    COUNT(*) - COUNT(DISTINCT FORMAT('%t|%s|%s', report_date, ad_id, country_code)) AS duplicated_keys,
    MIN(report_date) AS since,
    MAX(report_date) AS until
FROM `{project}.silver.ads_stag_unified`
WHERE {run_days}
GROUP BY platform
ORDER BY platform;
