-- ops.cost_monitoring: BigQuery cost per day (Vietnam time) x DAG x task, for the last 7 days.
-- Source: INFORMATION_SCHEMA.JOBS_BY_USER = every job the pipeline's service account ran.
--   dag / task come from the labels run_sql() puts on each query ('(no label)' otherwise).
--   Only top-level jobs (parent_job_id IS NULL): a script's own row already sums its statements.
--   Price: on-demand 6.25 USD per TiB billed; the first 1 TiB of each month is free.
-- The 7 days are replaced on each run (DELETE + INSERT in one transaction), so a rerun is safe.

-- 1. this run's numbers
CREATE TEMP TABLE new_cost AS
SELECT
    DATE(creation_time, 'Asia/Ho_Chi_Minh')                                    AS job_date,
    IFNULL((SELECT value FROM UNNEST(labels) WHERE key = 'dag'), '(no label)')  AS dag,
    IFNULL((SELECT value FROM UNNEST(labels) WHERE key = 'task'), '(no label)') AS task,
    COUNT(*)                                                                   AS jobs,
    ROUND(SUM(IFNULL(total_bytes_billed, 0)) / POW(1024, 3), 3)                AS gb_billed,
    ROUND(SUM(IFNULL(total_bytes_billed, 0)) / POW(1024, 4) * 6.25, 4)         AS cost_usd,
    CURRENT_TIMESTAMP()                                                        AS updated_at
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_USER
WHERE creation_time >= TIMESTAMP(DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 7 DAY), 'Asia/Ho_Chi_Minh')
  AND job_type = 'QUERY'
  AND parent_job_id IS NULL
GROUP BY job_date, dag, task;

-- 2. first run only: an empty table with the same columns
CREATE TABLE IF NOT EXISTS `{project}.ops.cost_monitoring`
PARTITION BY job_date
AS SELECT * FROM new_cost WHERE FALSE;

-- 3. replace the 7 days: any error -> nothing is changed
BEGIN TRANSACTION;
DELETE FROM `{project}.ops.cost_monitoring`
WHERE job_date >= DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 7 DAY);
INSERT INTO `{project}.ops.cost_monitoring` SELECT * FROM new_cost;
COMMIT TRANSACTION;

-- 4. result: yesterday (Vietnam time), one row per DAG
SELECT dag, SUM(jobs) AS jobs, ROUND(SUM(gb_billed), 3) AS gb_billed, ROUND(SUM(cost_usd), 4) AS cost_usd
FROM new_cost
WHERE job_date = DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 1 DAY)
GROUP BY dag
ORDER BY gb_billed DESC;
