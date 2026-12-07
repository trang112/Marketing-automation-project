"""
### ads_combined_ingest

Meta, TikTok and Google Ads numbers per ad, per day, per country -> BigQuery
`bronze.ads_<platform>_YYYYMMDD`, every day at 06:00 (Vietnam time).

```
resolve_run_date -> extract_<platform> -> load_<platform> (x 3 platforms) -> check_rows
    -> silver_ads -> gold_ads -> notify_done
```

- **resolve_run_date**: the days of this run, per platform (each platform has its own latest
  report date). Picked once, so retries use the same days.
- **extract**: the platform's API for its days -> DataFrame.
- **load**: one table per day, WRITE_TRUNCATE, schema `schemas/ads_bronze.json`. Red when the
  API returned 0 rows or the columns differ from the schema.
- **check_rows**: every day of the run: rows the API returned against rows in BigQuery.
  Runs when every load passed; red on any difference.
- **silver_ads**: `sql/silver_ads_stag_unified.sql`: every bronze ads table -> one table
  `silver.ads_stag_unified` (like pd.concat), assignment column names. Red on duplicated keys.
- **gold_ads**: `sql/gold_ads_by_level.sql`: silver -> `gold.fact_campaign` / `fact_adset` /
  `fact_ad` (one row per entity per day per country, + geo_region / campaign_objective /
  audience_type / creative_type from the names). Red when a table's spend_usd or impressions differ
  from silver, or when a name breaks the naming convention.
- **notify_done**: only after gold_ads passes -> Discord: bronze rows and days per platform,
  silver rows and duplicated keys, gold totals against silver.
  A task that fails for good (retries spent) posts its own error to Discord (alert_failure).

**Trigger by hand**: `run_date_from` / `run_date_to` (YYYY-MM-DD, both or neither) for a
backfill. Empty: the default window of `date_range()` in `common/dates.py`.

Code: `extract_ads/` (extract), `load/load.py` (BigQuery), `notify/discord.py` (Discord).
"""
import sys
from datetime import timedelta
from pathlib import Path

import pandas as pd
import pendulum
from airflow.sdk import DAG, Param, task

DAGS = Path(__file__).resolve().parent
sys.path.insert(0, str(DAGS))  # this folder: `extract_ads`, `load` imports
from extract_ads.ads_google import get_google_data  # noqa: E402
from extract_ads.ads_meta import get_meta  # noqa: E402
from extract_ads.ads_tiktok import get_tiktok  # noqa: E402
from common.dates import every_day  # noqa: E402
from extract_ads.common import date_range  # noqa: E402
from load.load import PROJECT_ID, load_df, run_sql  # noqa: E402
from notify.discord import alert_failure, report_done  # noqa: E402

DAG_ID = "ads_combined_ingest_transform"
DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"
SQL_DIR = DAGS / "sql"

# platform -> function that returns its DataFrame (columns = schemas/ads_bronze.json)
EXTRACTIONS = {
    "meta": get_meta,
    "tiktok": get_tiktok,
    "google": get_google_data,
}

with DAG(
    dag_id=DAG_ID,
    description="Meta + TikTok + Google Ads per day -> bronze.ads_<platform>_YYYYMMDD",
    start_date=pendulum.datetime(2026, 11, 29, tz="Asia/Ho_Chi_Minh"),
    schedule="0 6 * * *",        # 06:00 Vietnam time, every day
    catchup=False,               # keep the last run only, no backfill by default
    max_active_runs=1,           # the next run waits for this one
    default_args={
        "owner": "big_project_2",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": alert_failure,       # task fails for good -> Discord
    },
    tags=["ads", "bronze", "bigquery"],
    doc_md=__doc__,
    params={
        "run_date_from": Param(None, type=["null", "string"], pattern=DATE_PATTERN,
                               title="run_date_from", section="Backfill",
                               description="YYYY-MM-DD, first day included. Empty = default."),
        "run_date_to": Param(None, type=["null", "string"], pattern=DATE_PATTERN,
                             title="run_date_to", section="Backfill",
                             description="YYYY-MM-DD, last day included. Empty = default."),
    },
) as dag:

    @task
    def resolve_run_date(params=None):
        """Every day this run covers, per platform, oldest first. Picked once, so retries use the same days.
        -> {"meta": ["2026-11-23", ..., "2026-11-29"], "tiktok": [...], "google": [...]}
        """
        since = params["run_date_from"]
        until = params["run_date_to"]
        run_dates = {}
        for platform in EXTRACTIONS:
            dr = date_range(platform, since, until)
            run_dates[platform] = every_day(dr["since"],dr["until"])
            print(f"{platform}: {len(run_dates[platform])} days, "
                  f"{run_dates[platform][0]} -> {run_dates[platform][-1]}")
        return run_dates
    
    @task
    def extract_data(platform, run_dates):
        dates = run_dates[platform]
        get_data = EXTRACTIONS[platform]
        df = get_data(dates[0],dates[-1])
        return df

    @task
    def load_data(platform, df):
        """DataFrame -> bronze.ads_<platform>_YYYYMMDD. Return the rows per day, for check_rows."""
        loaded = load_df(df, "bronze", f"ads_{platform}")
        rows_by_day = {day: int(n) for day, n in df.groupby("report_date").size().items()}
        return {"platform": platform, "rows": loaded, "rows_by_day": rows_by_day}

    @task
    def check_rows(loaded, run_dates):
        """Every day of the run: rows the API returned against rows in BigQuery. Red on any difference.
        -> {"meta": {"rows": 577, "days": 1, "since": "2026-11-28", "until": "2026-11-28"}, ...}
        """
        checked, mismatched = {}, []
        print(f"{'platform':<10}{'date range':<26}{'API rows':>10}{'BigQuery rows':>15}  result")
        for r in loaded:
            platform, days = r["platform"], run_dates[r["platform"]]
            sql = (f"SELECT _TABLE_SUFFIX AS day, COUNT(*) AS n "
                   f"FROM `{PROJECT_ID}.bronze.ads_{platform}_*` "
                   f"WHERE _TABLE_SUFFIX BETWEEN '{days[0].replace('-', '')}' "
                   f"AND '{days[-1].replace('-', '')}' GROUP BY day")
            job = run_sql(sql, labels={"dag": DAG_ID, "task": "check_rows"})
            on_bq = {f"{x.day[:4]}-{x.day[4:6]}-{x.day[6:]}": x.n for x in job.result()}

            # every day of the run must match, also a day the API returned nothing for
            days_off = [day for day in days if on_bq.get(day, 0) != r["rows_by_day"].get(day, 0)]
            outcome = "OK" if not days_off else f"MISMATCH {len(days_off)} days: {days_off[:5]}"
            print(f"{platform:<10}{days[0] + ' -> ' + days[-1]:<26}{r['rows']:>10}"
                  f"{sum(on_bq.values()):>15}  {outcome}")
            if days_off:
                mismatched.append(platform)
            checked[platform] = {"rows": sum(on_bq.values()), "days": len(days),
                                 "since": days[0], "until": days[-1]}

        if mismatched:
            raise ValueError(f"Rows on BigQuery differ from the API for: {', '.join(mismatched)}. "
                             f"Clear that platform's extract task (with downstream) to run it again.")
        return checked

    @task
    def silver_ads():
        """bronze.ads_* -> silver.ads_stag_unified (concat + duplicated-key check).
        -> {"meta": {"rows": 4054, "duplicated_keys": 0, "since": "2026-11-23", "until": "2026-12-02"},
            "tiktok": {...}, "google": {...}}
        Only platforms as keys: notify_done loops over every value.
        """
        sql = (SQL_DIR / "silver_ads_stag_unified.sql").read_text()
        job = run_sql(sql, labels={"dag": DAG_ID, "task": "silver_ads"})
        silver = {}
        for r in job.result():          # the script's last SELECT: one row per platform
            print(dict(r))
            silver[r["platform"]] = {"rows": r["rows_"], "duplicated_keys": r["duplicated_keys"],
                                     "since": str(r["since"]), "until": str(r["until"])}  # date -> 'YYYY-MM-DD'
        return silver

    @task
    def gold_ads():
        """silver -> gold.fact_campaign / fact_adset / fact_ad (+ totals check against silver)."""
        sql = (SQL_DIR / "gold_ads_by_level.sql").read_text()
        job = run_sql(sql, labels={"dag": DAG_ID, "task": "gold_ads"})
        gold = {}
        for r in job.result():          # the script's last SELECT: one row per table
            print(dict(r))
            gold[r["table_name"]] = {"rows": r["rows_"], "spend_usd": str(r["spend_usd"]),  # Decimal -> str: exact
                                     "impressions": r["impressions"]}
        return gold

    @task
    def notify_done(checked, silver, gold):
        """Runs only when gold_ads passed -> Discord: check_rows' counts per platform, then
        silver's rows and duplicated keys, then each gold table's totals against silver."""
        rows = sum(s["rows"] for s in silver.values())
        dups = sum(s["duplicated_keys"] for s in silver.values())
        since = min(s["since"] for s in silver.values())     # 'YYYY-MM-DD' strings sort like dates
        until = max(s["until"] for s in silver.values())
        lines = [f"Silver ads_stag_unified: {rows:,} rows, duplicated keys: {dups}, since {since} -> until {until}",
                 "Gold vs silver (spend_usd / impressions):"]
        s = gold["silver.ads_stag_unified"]
        for table, g in gold.items():
            if table.startswith("gold."):
                same = g["spend_usd"] == s["spend_usd"] and g["impressions"] == s["impressions"]
                lines.append(f"- {table}: {g['rows']:,} rows, {g['spend_usd']} USD / "
                             f"{g['impressions']:,} impressions -> {'= silver' if same else 'DIFFERENT from silver'}")
        report_done(DAG_ID, checked, lines)

    # resolve_run_date >> extract_<platform> >> load_<platform> (x3) >> check_rows
    #     >> silver_ads >> gold_ads >> notify_done
    # Passing one task's result to the next sets the order. silver_ads and gold_ads take no
    # result, so their order is set with `>>`.
    run_dates = resolve_run_date()
    loaded = []
    for platform in EXTRACTIONS:
        df = extract_data.override(task_id=f"extract_{platform}")(platform, run_dates)
        loaded.append(load_data.override(task_id=f"load_{platform}")(platform, df))
    checked = check_rows(loaded, run_dates)
    silver = silver_ads()
    gold = gold_ads()
    checked >> silver >> gold
    notify_done(checked, silver, gold)