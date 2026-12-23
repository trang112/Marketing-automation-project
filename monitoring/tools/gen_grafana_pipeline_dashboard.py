"""Write the Grafana dashboard "Pipeline & BigQuery cost" as JSON (dashboard as code).

It reads the two tables the ops_monitoring DAG writes every day at 08:30:
    ops.gold_sla         : is gold up to date for every source (data contract 08:30)?
    ops.cost_monitoring  : BigQuery GB billed and cost per day x DAG x task

Layout: fits one screen (20 grid units high, about 750 px):
    y 0-4   : 6 numbers (contract today, days on time, last check, GB yesterday, GB 30 days, USD 30 days)
    y 4-13  : gold_sla per day x source (left) | GB billed per day and DAG (right)
    y 13-20 : cost per DAG (left)              | top 5 tasks by GB (right)

Every panel is one small BigQuery query (about 10 MB billed each), so the dashboard
does not refresh by itself: open it or press refresh.

Edit this script, never the JSON, then:
    python3 monitoring/tools/gen_grafana_pipeline_dashboard.py
    docker compose restart grafana        # on VM2, in monitoring/
"""
import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "grafana/provisioning/dashboards/json/pipeline_cost.json"
DS = {"type": "grafana-bigquery-datasource", "uid": "bigquery"}   # uid from datasources/bigquery.yaml
TABLE, TIME_SERIES = 1, 0                                         # query formats of the BigQuery plugin
TODAY = "CURRENT_DATE('Asia/Ho_Chi_Minh')"
SHORT_DAG = "REPLACE(dag, '_ingest_transform', '')"   # firebase_ingest_transform -> firebase

panel_id = [0]
def next_id():
    panel_id[0] += 1
    return panel_id[0]

def query(sql, fmt=TABLE):
    return {"refId": "A", "datasource": DS, "rawSql": sql, "rawQuery": True, "editorMode": "code",
            "format": fmt, "location": "US"}

def thresholds(*steps):
    """thresholds("red", 4, "green"): red below 4, green from 4."""
    s = [{"color": steps[0], "value": None}]
    for value, color in zip(steps[1::2], steps[2::2]):
        s.append({"color": color, "value": value})
    return {"mode": "absolute", "steps": s}

def stat(title, sql, x, unit, steps, desc="", decimals=None):
    """A number in the top line (w=4, h=4). Text values (like a time) are shown too."""
    d = {"unit": unit, "thresholds": steps, "color": {"mode": "thresholds"}}
    if decimals is not None:
        d["decimals"] = decimals
    return {"id": next_id(), "type": "stat", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": 0, "w": 4, "h": 4}, "targets": [query(sql)],
            "fieldConfig": {"defaults": d, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/", "values": False},
                        "colorMode": "background", "graphMode": "none", "textMode": "value",
                        "justifyMode": "center", "orientation": "auto", "wideLayout": True}}

def table(title, sql, x, y, w, h, overrides=None, desc=""):
    """A compact table (small rows, so more rows fit)."""
    return {"id": next_id(), "type": "table", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [query(sql)],
            "fieldConfig": {"defaults": {"custom": {"align": "auto", "minWidth": 60}}, "overrides": overrides or []},
            "options": {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}}}

panels = []

# --- Line 1: six numbers -----------------------------------------------------------------------
panels.append(stat("On time today", f"""
SELECT COUNTIF(on_time) AS sources_on_time
FROM `ops.gold_sla`
WHERE check_date = {TODAY}""", 0, "none", thresholds("red", 4, "green"),
    "Out of 4 (meta, google, tiktok, firebase). 0 before 08:30 is normal: ops_monitoring has not run yet."))
panels.append(stat("Days 4/4 (30 d)", f"""
SELECT COUNT(*) AS days_ok
FROM (
  SELECT check_date FROM `ops.gold_sla`
  WHERE check_date > DATE_SUB({TODAY}, INTERVAL 30 DAY)
  GROUP BY check_date
  HAVING LOGICAL_AND(on_time)
)""", 4, "none", thresholds("blue"), "Days where all 4 sources were on time."))
panels.append(stat("Last check (VN)", """
SELECT FORMAT_TIMESTAMP('%d/%m %H:%M', MAX(checked_at), 'Asia/Ho_Chi_Minh') AS last_check
FROM `ops.gold_sla`""", 8, "string", thresholds("blue"),
    "When ops_monitoring last wrote gold_sla. Not today after 09:00 = Airflow did not run."))
panels.append(stat("GB yesterday", f"""
SELECT ROUND(SUM(gb_billed), 2) AS gb
FROM `ops.cost_monitoring`
WHERE job_date = DATE_SUB({TODAY}, INTERVAL 1 DAY)""", 12, "decgbytes",
    thresholds("green", 30, "red"), "Over 30 GB a day = more than 1 TB free per month / 31 days.", decimals=2))
panels.append(stat("GB (30 d)", f"""
SELECT ROUND(SUM(gb_billed), 1) AS gb
FROM `ops.cost_monitoring`
WHERE job_date > DATE_SUB({TODAY}, INTERVAL 30 DAY)""", 16, "decgbytes",
    thresholds("green", 500, "orange", 1000, "red"), "Free tier: 1 TB (1,000 GB) per month.", decimals=1))
panels.append(stat("USD (30 d)", f"""
SELECT ROUND(SUM(cost_usd), 2) AS usd
FROM `ops.cost_monitoring`
WHERE job_date > DATE_SUB({TODAY}, INTERVAL 30 DAY)""", 20, "currencyUSD",
    thresholds("green", 5, "orange", 20, "red"), "On-demand price, before the free tier.", decimals=2))

# --- Line 2: data contract per day | GB per day ------------------------------------------------
on_time_cells = [{"matcher": {"id": "byType", "options": "boolean"},
                  "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                 {"id": "custom.align", "value": "center"},
                                 {"id": "mappings", "value": [{"type": "value", "options": {
                                     "true": {"text": "on time", "color": "green", "index": 0},
                                     "false": {"text": "LATE", "color": "red", "index": 1}}}]}]}]
panels.append(table("Data contract 08:30 · gold on time per source", f"""
SELECT FORMAT_DATE('%d/%m', check_date) AS day,
       LOGICAL_AND(IF(source = 'meta', on_time, NULL))     AS meta,
       LOGICAL_AND(IF(source = 'google', on_time, NULL))   AS google,
       LOGICAL_AND(IF(source = 'tiktok', on_time, NULL))   AS tiktok,
       LOGICAL_AND(IF(source = 'firebase', on_time, NULL)) AS firebase
FROM `ops.gold_sla`
WHERE check_date > DATE_SUB({TODAY}, INTERVAL 14 DAY)
GROUP BY check_date
ORDER BY check_date DESC""", 0, 4, 10, 9, on_time_cells,
    "One row per day (last 14). LATE = gold did not have the source's latest day at 08:30."))
panels.append({"id": next_id(), "type": "timeseries", "title": "GB billed per day and DAG (last 30 days)", "datasource": DS,
               "gridPos": {"x": 10, "y": 4, "w": 14, "h": 9},
               "targets": [query(f"""
SELECT TIMESTAMP(job_date) AS time, {SHORT_DAG} AS dag, ROUND(SUM(gb_billed), 2) AS gb
FROM `ops.cost_monitoring`
WHERE job_date > DATE_SUB({TODAY}, INTERVAL 30 DAY)
GROUP BY 1, 2
ORDER BY 1""", TIME_SERIES)],
               "fieldConfig": {"defaults": {"unit": "decgbytes", "color": {"mode": "palette-classic"}, "displayName": "${__field.labels.dag}",
                                            "custom": {"drawStyle": "bars", "fillOpacity": 80, "stacking": {"mode": "normal"},
                                                       "showPoints": "never", "lineWidth": 1}},
                               "overrides": []},
               "options": {"legend": {"displayMode": "list", "placement": "right", "showLegend": True},
                           "tooltip": {"mode": "multi", "sort": "desc"}}})

# --- Line 3: cost per DAG | top tasks ----------------------------------------------------------
panels.append(table("Cost per DAG (last 7 days)", f"""
SELECT {SHORT_DAG} AS dag, SUM(jobs) AS jobs, ROUND(SUM(gb_billed), 2) AS gb_billed, ROUND(SUM(cost_usd), 4) AS cost_usd
FROM `ops.cost_monitoring`
WHERE job_date > DATE_SUB({TODAY}, INTERVAL 7 DAY)
GROUP BY dag
ORDER BY gb_billed DESC""", 0, 13, 12, 7))
panels.append(table("Top 5 tasks by GB (last 7 days)", f"""
SELECT task, {SHORT_DAG} AS dag, ROUND(SUM(gb_billed), 2) AS gb_billed, ROUND(SUM(cost_usd), 4) AS cost_usd
FROM `ops.cost_monitoring`
WHERE job_date > DATE_SUB({TODAY}, INTERVAL 7 DAY)
GROUP BY task, dag
ORDER BY gb_billed DESC
LIMIT 5""", 12, 13, 12, 7))

dashboard = {"uid": "pipeline-cost", "title": "Big Project 2 · Pipeline & BigQuery cost",
             "tags": ["pipeline", "bigquery", "big-project-2"], "timezone": "browser",
             "refresh": "", "schemaVersion": 39, "version": 2, "editable": True,
             "time": {"from": "now-30d", "to": "now"},
             "description": "Data contract (ops.gold_sla) and BigQuery cost (ops.cost_monitoring), written by the ops_monitoring DAG at 08:30.",
             "panels": panels, "templating": {"list": []}, "annotations": {"list": []}}

OUT.write_text(json.dumps(dashboard, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print("wrote", OUT, len(panels), "panels")
