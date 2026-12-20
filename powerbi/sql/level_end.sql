-- Power BI table level_end: finished plays per user per day per level and result (win / lose / quit / exit).
SELECT
    event_date,
    user_pseudo_id,
    level,
    result,
    COUNT(*) AS plays
FROM `potent-cedar-502509-i1.gold.event_level_end`
GROUP BY event_date, user_pseudo_id, level, result
