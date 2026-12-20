-- Power BI table ad_impression: in-game ad revenue per user per day per format and placement.
-- value = revenue in USD. placement is cleaned: NULL / 'null' -> '(none)', 'InGame' = 'ingame'.
SELECT
    event_date,
    user_pseudo_id,
    IFNULL(ad_format, '(unknown)') AS ad_format,
    IF(placement IS NULL OR LOWER(placement) = 'null', '(none)', LOWER(placement)) AS placement,
    COUNT(*)   AS impressions,
    SUM(value) AS ad_revenue_usd
FROM `potent-cedar-502509-i1.gold.event_ad_impression`
GROUP BY event_date, user_pseudo_id, ad_format, placement
