-- One day of GA4 / Firebase events: the instructor's events_intraday_{day} -> our bronze, replaced.
-- Reads only that day's table (about 60-70 MB); the source is read only.
-- Filled in by dags/firebase_ingest_transform.py: {project} (GCP_PROJECT_ID in .env),
-- {source} (the instructor's GA4 dataset), {day} (e.g. 20261201).
CREATE OR REPLACE TABLE `{project}.bronze.events_intraday_{day}` AS
SELECT
  *,
  CURRENT_TIMESTAMP() AS extracted_at      -- when this copy was made
FROM `{source}.events_intraday_{day}`
