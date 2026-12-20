-- Power BI table level_start: level starts per user per day per level (players reaching a level).
SELECT
    event_date,
    user_pseudo_id,
    level,
    COUNT(*) AS starts
FROM `potent-cedar-502509-i1.gold.event_level_start`
GROUP BY event_date, user_pseudo_id, level
