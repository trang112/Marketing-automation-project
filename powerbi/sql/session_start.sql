-- Power BI table session_start: sessions per user per day (DAU, sessions / DAU, retention).
SELECT
    event_date,
    user_pseudo_id,
    platform,
    app_version,
    COUNT(*) AS sessions
FROM `potent-cedar-502509-i1.gold.event_session_start`
GROUP BY event_date, user_pseudo_id, platform, app_version
