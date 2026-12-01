-- One day of GA4 / Firebase events: the instructor's events_intraday_{day} -> our bronze, replaced.
-- Reads only that day's table (about 60-70 MB); the source is read only.
-- {project}, {source}, {day} are filled in by dags/firebase_ingest.py (e.g. {day} = 20261201).
CREATE OR REPLACE TABLE `potent-cedar-502509-i1.bronze.events_intraday_{day}` AS
SELECT
  *,
  CURRENT_TIMESTAMP() AS extracted_at      -- when this copy was made
FROM `sound-machine-513207-u6.candycrushsaga.events_intraday_{day}`
