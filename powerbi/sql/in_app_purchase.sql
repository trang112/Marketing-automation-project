-- Power BI table in_app_purchase: IAP revenue per user per day per product.
-- Revenue = event_value_in_usd (price is in local currency micros, iap_purchase has no USD value).
SELECT
    event_date,
    user_pseudo_id,
    product_id,
    COUNT(*)                AS purchases,
    SUM(event_value_in_usd) AS revenue_usd
FROM `potent-cedar-502509-i1.gold.event_in_app_purchase`
GROUP BY event_date, user_pseudo_id, product_id
