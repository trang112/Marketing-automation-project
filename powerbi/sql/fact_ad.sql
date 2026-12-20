-- Power BI table fact_ad: gold.fact_ad as it is (one row per ad per day per country).
-- ad_label: the same ad_name runs in several adsets, so the last 4 digits of ad_id tell the ads apart.
SELECT
    report_date,
    platform,
    campaign_name,
    adset_name,
    ad_id,
    ad_name,
    CONCAT(ad_name, ' #', SUBSTR(ad_id, -4)) AS ad_label,
    geo_region,
    campaign_objective,
    audience_type,
    creative_type,
    country_code,
    CAST(spend_usd AS FLOAT64)          AS spend_usd,
    impressions,
    clicks,
    installs,
    purchases,
    CAST(purchase_value_usd AS FLOAT64) AS purchase_value_usd
FROM `potent-cedar-502509-i1.gold.fact_ad`
