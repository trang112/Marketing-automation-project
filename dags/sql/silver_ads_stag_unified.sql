-- Silver: every bronze.ads_<platform>_YYYYMMDD table -> one table, like pd.concat([df_meta, df_tiktok, df_google]).
-- Rebuilt from all of bronze each run. Bronze already keeps the latest numbers per day
-- (WRITE_TRUNCATE), so no MERGE is needed here.
-- Then: check duplicated keys, like df.duplicated(KHOA).sum() == 0.

-- 1. Concat the 3 platforms, with the assignment's column names
CREATE OR REPLACE TABLE `potent-cedar-502509-i1.silver.ads_stag_unified`
PARTITION BY report_date
CLUSTER BY platform, campaign_id
AS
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
FROM `potent-cedar-502509-i1.bronze.ads_*`;      -- ads_meta_*, ads_tiktok_*, ads_google_*

-- 2. Duplicated keys must be 0 (KHOA = report_date, platform, ad_id, country_code)
ASSERT (
    SELECT COUNT(*) - COUNT(DISTINCT FORMAT('%t|%s|%s|%s', report_date, platform, ad_id, country_code))
    FROM `potent-cedar-502509-i1.silver.ads_stag_unified`
) = 0 AS 'silver.ads_stag_unified has duplicated keys (report_date, platform, ad_id, country_code)';

-- 3. Result for the DAG log and the Discord message: rows and duplicated keys per platform
SELECT
    platform,
    COUNT(*) AS rows_,
    COUNT(*) - COUNT(DISTINCT FORMAT('%t|%s|%s', report_date, ad_id, country_code)) AS duplicated_keys,
    MIN(report_date) AS since,
    MAX(report_date) AS until
FROM `potent-cedar-502509-i1.silver.ads_stag_unified`
GROUP BY platform
ORDER BY platform;
