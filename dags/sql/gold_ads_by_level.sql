-- Gold: silver.ads_stag_unified -> 3 fact tables, one row per entity per day per country.
--   fact_campaign : per day, per campaign, per country
--   fact_adset    : per day, per adset, per country
--   fact_ad       : per day, per ad, per country (same grain as silver)
-- Rebuilt from all of silver each run, like silver. Then: each table's total spend_usd and
-- impressions must equal silver's.

-- 1. fact_campaign
CREATE OR REPLACE TABLE `potent-cedar-502509-i1.gold.fact_campaign`
PARTITION BY report_date
CLUSTER BY platform, campaign_id
AS
SELECT
    report_date,
    platform,
    account_id,
    ANY_VALUE(account_name)  AS account_name,
    campaign_id,
    ANY_VALUE(campaign_name) AS campaign_name,
    country_code,
    SUM(spend_usd)           AS spend_usd,
    SUM(impressions)         AS impressions,
    SUM(clicks)              AS clicks,
    SUM(installs)            AS installs,
    SUM(purchases)           AS purchases,
    SUM(purchase_value_usd)  AS purchase_value_usd
FROM `potent-cedar-502509-i1.silver.ads_stag_unified`
GROUP BY report_date, platform, account_id, campaign_id, country_code;

-- 2. fact_adset: + adset_id
CREATE OR REPLACE TABLE `potent-cedar-502509-i1.gold.fact_adset`
PARTITION BY report_date
CLUSTER BY platform, campaign_id, adset_id
AS
SELECT
    report_date,
    platform,
    account_id,
    ANY_VALUE(account_name)  AS account_name,
    campaign_id,
    ANY_VALUE(campaign_name) AS campaign_name,
    adset_id,
    ANY_VALUE(adset_name)    AS adset_name,
    country_code,
    SUM(spend_usd)           AS spend_usd,
    SUM(impressions)         AS impressions,
    SUM(clicks)              AS clicks,
    SUM(installs)            AS installs,
    SUM(purchases)           AS purchases,
    SUM(purchase_value_usd)  AS purchase_value_usd
FROM `potent-cedar-502509-i1.silver.ads_stag_unified`
GROUP BY report_date, platform, account_id, campaign_id, adset_id, country_code;

-- 3. fact_ad: + ad_id
CREATE OR REPLACE TABLE `potent-cedar-502509-i1.gold.fact_ad`
PARTITION BY report_date
CLUSTER BY platform, campaign_id, adset_id
AS
SELECT
    report_date,
    platform,
    account_id,
    ANY_VALUE(account_name)  AS account_name,
    campaign_id,
    ANY_VALUE(campaign_name) AS campaign_name,
    adset_id,
    ANY_VALUE(adset_name)    AS adset_name,
    ad_id,
    ANY_VALUE(ad_name)       AS ad_name,
    country_code,
    SUM(spend_usd)           AS spend_usd,
    SUM(impressions)         AS impressions,
    SUM(clicks)              AS clicks,
    SUM(installs)            AS installs,
    SUM(purchases)           AS purchases,
    SUM(purchase_value_usd)  AS purchase_value_usd
FROM `potent-cedar-502509-i1.silver.ads_stag_unified`
GROUP BY report_date, platform, account_id, campaign_id, adset_id, ad_id, country_code;

-- 4. Check: total spend_usd and impressions of each fact table = silver's
ASSERT (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_campaign`)
     = (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.silver.ads_stag_unified`)
  AS 'gold.fact_campaign: spend_usd or impressions differ from silver';

ASSERT (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_adset`)
     = (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.silver.ads_stag_unified`)
  AS 'gold.fact_adset: spend_usd or impressions differ from silver';

ASSERT (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_ad`)
     = (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.silver.ads_stag_unified`)
  AS 'gold.fact_ad: spend_usd or impressions differ from silver';

-- 5. Result for the DAG log: the totals that were compared
SELECT 'silver.ads_stag_unified' AS table_name, COUNT(*) AS rows_, SUM(spend_usd) AS spend_usd, SUM(impressions) AS impressions
FROM `potent-cedar-502509-i1.silver.ads_stag_unified`
UNION ALL
SELECT 'gold.fact_campaign', COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_campaign`
UNION ALL
SELECT 'gold.fact_adset',    COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_adset`
UNION ALL
SELECT 'gold.fact_ad',       COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_ad`;
