-- Power BI table dim_user: one row per GA4 user, joined to every GA4 table on user_pseudo_id.
--   install_date : earliest user_first_touch_timestamp (UTC, like event_date)
--   is_new_user  : installed on or after the first day we have -> only these users are in cohorts
--   cohort_label : install week (Monday) + its number of users, e.g. '02/11 · 512 users'
--   RFM          : R = days since last active, F = active days, M = IAP + ad revenue (USD), all-time
--   revenue_group: top 1% users by revenue ('whales') vs the rest
WITH events AS (            -- user columns only, from the 5 GA4 tables the dashboard uses
    SELECT user_pseudo_id, event_date, user_first_touch_timestamp, platform FROM `potent-cedar-502509-i1.gold.event_session_start`
    UNION ALL
    SELECT user_pseudo_id, event_date, user_first_touch_timestamp, platform FROM `potent-cedar-502509-i1.gold.event_level_start`
    UNION ALL
    SELECT user_pseudo_id, event_date, user_first_touch_timestamp, platform FROM `potent-cedar-502509-i1.gold.event_level_end`
    UNION ALL
    SELECT user_pseudo_id, event_date, user_first_touch_timestamp, platform FROM `potent-cedar-502509-i1.gold.event_ad_impression`
    UNION ALL
    SELECT user_pseudo_id, event_date, user_first_touch_timestamp, platform FROM `potent-cedar-502509-i1.gold.event_in_app_purchase`
),
users AS (
    SELECT
        user_pseudo_id,
        APPROX_TOP_COUNT(platform, 1)[OFFSET(0)].value          AS platform,
        DATE(TIMESTAMP_MICROS(MIN(user_first_touch_timestamp))) AS install_date,
        MIN(event_date)                                         AS first_active_date,
        MAX(event_date)                                         AS last_active_date,
        COUNT(DISTINCT event_date)                              AS active_days
    FROM events
    GROUP BY user_pseudo_id
),
iap AS (
    SELECT user_pseudo_id, SUM(event_value_in_usd) AS iap_revenue_usd
    FROM `potent-cedar-502509-i1.gold.event_in_app_purchase`
    GROUP BY user_pseudo_id
),
ads AS (
    SELECT user_pseudo_id, SUM(value) AS ad_revenue_usd
    FROM `potent-cedar-502509-i1.gold.event_ad_impression`
    GROUP BY user_pseudo_id
),
measured AS (
    SELECT
        u.*,
        u.install_date >= MIN(u.first_active_date) OVER () AS is_new_user,
        DATE_TRUNC(u.install_date, WEEK(MONDAY))           AS install_week,
        DATE_DIFF(MAX(u.last_active_date) OVER (), u.last_active_date, DAY) AS recency_days,
        IFNULL(iap.iap_revenue_usd, 0) AS iap_revenue_usd,
        IFNULL(ads.ad_revenue_usd, 0)  AS ad_revenue_usd,
        IFNULL(iap.iap_revenue_usd, 0) + IFNULL(ads.ad_revenue_usd, 0) AS revenue_usd
    FROM users u
    LEFT JOIN iap USING (user_pseudo_id)
    LEFT JOIN ads USING (user_pseudo_id)
),
scored AS (
    SELECT
        *,
        CASE WHEN recency_days <= 2 THEN 3 WHEN recency_days <= 9 THEN 2 ELSE 1 END AS r_score,
        CASE WHEN active_days >= 6 THEN 3 WHEN active_days >= 3 THEN 2 ELSE 1 END   AS f_score,
        CASE WHEN iap_revenue_usd > 0 OR revenue_usd >= 5 THEN 3
             WHEN revenue_usd >= 0.25 THEN 2 ELSE 1 END                            AS m_score,
        ROW_NUMBER() OVER (ORDER BY revenue_usd DESC) AS revenue_rank,
        COUNT(*) OVER ()                              AS all_users,
        COUNTIF(is_new_user) OVER (PARTITION BY install_week) AS week_new_users
    FROM measured
)
SELECT
    user_pseudo_id,
    platform,
    install_date,
    install_week,
    is_new_user,
    IF(is_new_user, CONCAT(FORMAT_DATE('%d/%m', install_week), ' · ', CAST(week_new_users AS STRING), ' users'),
       'Installed before data') AS cohort_label,
    IF(is_new_user, install_week, DATE '1900-01-01') AS cohort_sort,
    last_active_date,
    recency_days,
    active_days,
    iap_revenue_usd,
    ad_revenue_usd,
    revenue_usd,
    r_score,
    f_score,
    m_score,
    CASE
        WHEN m_score = 3 AND r_score >= 2 THEN 'VIP'
        WHEN m_score = 3                  THEN 'VIP at risk'
        WHEN f_score = 3 AND r_score >= 2 THEN 'Loyal'
        WHEN r_score = 3 AND f_score = 1  THEN 'New'
        WHEN r_score = 1 AND f_score >= 2 THEN 'At risk'
        WHEN r_score = 1                  THEN 'Churned'
        ELSE 'Casual'
    END AS rfm_segment,
    CASE
        WHEN m_score = 3 AND r_score >= 2 THEN 1
        WHEN m_score = 3                  THEN 2
        WHEN f_score = 3 AND r_score >= 2 THEN 3
        WHEN r_score = 3 AND f_score = 1  THEN 4
        WHEN r_score = 1 AND f_score >= 2 THEN 6
        WHEN r_score = 1                  THEN 7
        ELSE 5
    END AS rfm_order,
    IF(revenue_rank <= CEIL(all_users * 0.01), 'Top 1% spenders', 'Other 99%') AS revenue_group
FROM scored
