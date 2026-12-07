-- Gold: silver.ads_stag_unified -> 3 fact tables, one row per entity per day per country.
--   fact_campaign : per day, per campaign, per country
--   fact_adset    : per day, per adset, per country
--   fact_ad       : per day, per ad, per country (same grain as silver)
-- Rebuilt from all of silver each run, like silver. Then: each table's total spend_usd and
-- impressions must equal silver's.
--
-- Segment columns, read from the naming convention:
--   campaign_name  <game>_<FB|GG|TT>_<IOS|AND>_<region>_<objective>_<YYYYMM>  e.g. BBS_FB_IOS_SEA_INSTALL_202605
--   adset_name     <region>_<audience>_...                                    e.g. SEA_Lookalike_Payers_TH-VN
--   ad_name        <creative>_...                                             e.g. PLAY_Gameplay30s_v2
--   geo_region         T1 / EA / SEA / LATAM   (campaign level: all 3 tables)
--   campaign_objective INSTALL / VALUE         (campaign level: all 3 tables)
--   audience_type      Broad / Interest / Lookalike (adset level: fact_adset, fact_ad)
--   creative_type      VID / PLAY / IMG        (ad level: fact_ad only)
-- A campaign holds several audiences and creatives, so fact_campaign cannot carry them.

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
    ANY_VALUE(SPLIT(campaign_name, '_')[SAFE_OFFSET(3)]) AS geo_region,
    ANY_VALUE(SPLIT(campaign_name, '_')[SAFE_OFFSET(4)]) AS campaign_objective,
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
    ANY_VALUE(SPLIT(campaign_name, '_')[SAFE_OFFSET(3)]) AS geo_region,
    ANY_VALUE(SPLIT(campaign_name, '_')[SAFE_OFFSET(4)]) AS campaign_objective,
    ANY_VALUE(SPLIT(adset_name, '_')[SAFE_OFFSET(1)])    AS audience_type,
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
    ANY_VALUE(SPLIT(campaign_name, '_')[SAFE_OFFSET(3)]) AS geo_region,
    ANY_VALUE(SPLIT(campaign_name, '_')[SAFE_OFFSET(4)]) AS campaign_objective,
    ANY_VALUE(SPLIT(adset_name, '_')[SAFE_OFFSET(1)])    AS audience_type,
    ANY_VALUE(SPLIT(ad_name, '_')[SAFE_OFFSET(0)])       AS creative_type,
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

-- 5. Check: every segment column follows the naming convention (a new or misspelled name -> red)
ASSERT (
    SELECT COUNTIF(geo_region IS NULL OR geo_region NOT IN ('T1', 'EA', 'SEA', 'LATAM'))
         + COUNTIF(campaign_objective IS NULL OR campaign_objective NOT IN ('INSTALL', 'VALUE'))
         + COUNTIF(audience_type IS NULL OR audience_type NOT IN ('Broad', 'Interest', 'Lookalike'))
         + COUNTIF(creative_type IS NULL OR creative_type NOT IN ('VID', 'PLAY', 'IMG'))
    FROM `potent-cedar-502509-i1.gold.fact_ad`
) = 0 AS 'gold.fact_ad: a campaign/adset/ad name does not follow the naming convention (see the header of gold_ads_by_level.sql)';

-- 6. Result for the DAG log: the totals that were compared
SELECT 'silver.ads_stag_unified' AS table_name, COUNT(*) AS rows_, SUM(spend_usd) AS spend_usd, SUM(impressions) AS impressions
FROM `potent-cedar-502509-i1.silver.ads_stag_unified`
UNION ALL
SELECT 'gold.fact_campaign', COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_campaign`
UNION ALL
SELECT 'gold.fact_adset',    COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_adset`
UNION ALL
SELECT 'gold.fact_ad',       COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_ad`;
