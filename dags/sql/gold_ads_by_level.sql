-- Gold: silver.ads_stag_unified -> 3 fact tables, one row per entity per day per country.
--   fact_campaign : per day, per campaign, per country
--   fact_adset    : per day, per adset, per country
--   fact_ad       : per day, per ad, per country (same grain as silver)
-- Only this run's days: the DAG fills in {run_days} (run_filters in ads_combined_ingest_transform.py):
--   (platform = 'meta' AND report_date BETWEEN '2026-12-13' AND '2026-12-19') OR ...
--   (inside a BETWEEN over every platform's days, so only those partitions are read)
-- Steps: compute these days into temp tables -> check them against silver -> replace these days
-- in the 3 gold tables in one transaction (DELETE + INSERT: a gold row is a sum over silver, so the
-- day is recomputed whole, no MERGE needed). Other days are not touched.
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

-- 1. fact_campaign: this run's days
CREATE TEMP TABLE new_campaign AS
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
WHERE {run_days}
GROUP BY report_date, platform, account_id, campaign_id, country_code;

-- 2. fact_adset: + adset_id
CREATE TEMP TABLE new_adset AS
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
WHERE {run_days}
GROUP BY report_date, platform, account_id, campaign_id, adset_id, country_code;

-- 3. fact_ad: + ad_id
CREATE TEMP TABLE new_ad AS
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
WHERE {run_days}
GROUP BY report_date, platform, account_id, campaign_id, adset_id, ad_id, country_code;

-- 4. Check (before writing): total spend_usd and impressions of each table = silver's, these days
ASSERT (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM new_campaign)
     = (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.silver.ads_stag_unified` WHERE {run_days})
  AS 'gold.fact_campaign: spend_usd or impressions differ from silver';

ASSERT (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM new_adset)
     = (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.silver.ads_stag_unified` WHERE {run_days})
  AS 'gold.fact_adset: spend_usd or impressions differ from silver';

ASSERT (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM new_ad)
     = (SELECT AS STRUCT SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.silver.ads_stag_unified` WHERE {run_days})
  AS 'gold.fact_ad: spend_usd or impressions differ from silver';

-- 5. Check (before writing): every segment column follows the naming convention (a new or misspelled name -> red)
ASSERT (
    SELECT COUNTIF(geo_region IS NULL OR geo_region NOT IN ('T1', 'EA', 'SEA', 'LATAM'))
         + COUNTIF(campaign_objective IS NULL OR campaign_objective NOT IN ('INSTALL', 'VALUE'))
         + COUNTIF(audience_type IS NULL OR audience_type NOT IN ('Broad', 'Interest', 'Lookalike'))
         + COUNTIF(creative_type IS NULL OR creative_type NOT IN ('VID', 'PLAY', 'IMG'))
    FROM new_ad
) = 0 AS 'gold.fact_ad: a campaign/adset/ad name does not follow the naming convention (see the header of gold_ads_by_level.sql)';

-- 6. First run only: empty tables with the temp tables' columns
CREATE TABLE IF NOT EXISTS `potent-cedar-502509-i1.gold.fact_campaign`
PARTITION BY report_date
CLUSTER BY platform, campaign_id
AS SELECT * FROM new_campaign WHERE FALSE;

CREATE TABLE IF NOT EXISTS `potent-cedar-502509-i1.gold.fact_adset`
PARTITION BY report_date
CLUSTER BY platform, campaign_id, adset_id
AS SELECT * FROM new_adset WHERE FALSE;

CREATE TABLE IF NOT EXISTS `potent-cedar-502509-i1.gold.fact_ad`
PARTITION BY report_date
CLUSTER BY platform, campaign_id, adset_id
AS SELECT * FROM new_ad WHERE FALSE;

-- 7. Replace these days in the 3 tables together: any error -> nothing is changed
BEGIN TRANSACTION;

DELETE FROM `potent-cedar-502509-i1.gold.fact_campaign` WHERE {run_days};
INSERT INTO `potent-cedar-502509-i1.gold.fact_campaign` SELECT * FROM new_campaign;

DELETE FROM `potent-cedar-502509-i1.gold.fact_adset` WHERE {run_days};
INSERT INTO `potent-cedar-502509-i1.gold.fact_adset` SELECT * FROM new_adset;

DELETE FROM `potent-cedar-502509-i1.gold.fact_ad` WHERE {run_days};
INSERT INTO `potent-cedar-502509-i1.gold.fact_ad` SELECT * FROM new_ad;

COMMIT TRANSACTION;

-- 8. Result for the DAG log: the totals of this run's days, read back from the tables
SELECT 'silver.ads_stag_unified' AS table_name, COUNT(*) AS rows_, SUM(spend_usd) AS spend_usd, SUM(impressions) AS impressions
FROM `potent-cedar-502509-i1.silver.ads_stag_unified` WHERE {run_days}
UNION ALL
SELECT 'gold.fact_campaign', COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_campaign` WHERE {run_days}
UNION ALL
SELECT 'gold.fact_adset',    COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_adset` WHERE {run_days}
UNION ALL
SELECT 'gold.fact_ad',       COUNT(*), SUM(spend_usd), SUM(impressions) FROM `potent-cedar-502509-i1.gold.fact_ad` WHERE {run_days};
