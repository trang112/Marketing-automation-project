"""
### ads_combined_ingest_transform

Meta, TikTok and Google Ads numbers per ad, per day, per country -> BigQuery
`bronze.ads_<platform>_YYYYMMDD` -> `silver.ads_stag_unified` -> `gold.fact_*`, every day at 07:20
(Vietnam time): a report date's numbers land at about 07:10 the next morning (00:10 UTC).

```
resolve_run_date -> extract_<platform> -> load_<platform> (x 3 platforms) -> check_rows
    -> check_api -> silver_ads -> gold_ads -> notify_done
```

- **resolve_run_date**: the days of this run, per platform (each platform has its own latest
  report date). Picked once, so retries use the same days.
- **extract**: the platform's API for its days -> DataFrame.
- **load**: one table per day, WRITE_TRUNCATE, schema `schemas/ads_bronze.json`. Red when the
  API returned 0 rows or the columns differ from the schema.
- **check_rows**: every day of the run: rows the API returned against rows in BigQuery.
  Runs when every load passed; red on any difference.
- **check_api**: check_rows only proves DataFrame = bronze. This one asks each API again, at
  account level (Meta level=account, TikTok AUCTION_ADVERTISER, Google `from customer`), for
  spend and impressions per account per day, and compares them with bronze's sums. TikTok and
  Google also give the number of rows of the ad-level request (total_number / totalResultsCount),
  compared with bronze's rows. Catches pages or ads the extract missed. Red on any difference.
- **silver_ads**: `sql/silver_ads_stag_unified.sql`: only this run's days of bronze (filtered on
  `_TABLE_SUFFIX`) -> MERGE into `silver.ads_stag_unified` (partitioned by report_date), assignment
  column names. Red on duplicated keys or when silver's rows for these days differ from bronze's.
- **gold_ads**: `sql/gold_ads_by_level.sql`: this run's days of silver -> `gold.fact_campaign` /
  `fact_adset` / `fact_ad` (one row per entity per day per country, + geo_region /
  campaign_objective / audience_type / creative_type from the names). These days are replaced in
  one transaction (DELETE + INSERT). Red when a table's spend_usd or impressions differ from silver
  for these days, or when a name breaks the naming convention.
- **notify_done**: only after gold_ads passes -> Discord: bronze rows and days per platform,
  API totals against bronze, silver rows and duplicated keys, gold totals against silver.

Silver and gold only touch this run's days: each run reads and writes ~7 days, however long
the history grows (no full rebuild, no limit on tables per query or partitions per job).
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
from extract_ads.ads_google import get_google_data, get_google_totals  # noqa: E402
from extract_ads.ads_meta import get_meta, get_meta_totals  # noqa: E402
from extract_ads.ads_tiktok import get_tiktok, get_tiktok_totals  # noqa: E402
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
# platform -> function that returns its account totals per day (+ rows), for check_api
TOTALS = {
    "meta": get_meta_totals,
    "tiktok": get_tiktok_totals,
    "google": get_google_totals,
}


def run_filters(sql, run_dates):
    """Put our project and this run's days into a silver / gold SQL file, per platform:
    {project}    : PROJECT_ID (GCP_PROJECT_ID in .env)
    {bronze_days}: _TABLE_SUFFIX BETWEEN 'meta_20261213' AND 'meta_20261219' OR ...   (bronze.ads_*)
    {run_days}   : (report_date BETWEEN '2026-12-13' AND '2026-12-19' AND
                    ((platform = 'meta' AND report_date BETWEEN '2026-12-13' AND '2026-12-19') OR ...))
                   the first BETWEEN (every platform's days) lets BigQuery read only those partitions
    {since} / {until}: first and last day over every platform.
    """
    since = min(d[0] for d in run_dates.values())
    until = max(d[-1] for d in run_dates.values())
    bronze_days, run_days = [], []
    for platform, days in run_dates.items():
        bronze_days.append(f"_TABLE_SUFFIX BETWEEN '{platform}_{days[0].replace('-', '')}' "
                           f"AND '{platform}_{days[-1].replace('-', '')}'")
        run_days.append(f"(platform = '{platform}' AND report_date BETWEEN '{days[0]}' AND '{days[-1]}')")
    return (sql.replace("{project}", PROJECT_ID)
               .replace("{bronze_days}", "(" + " OR ".join(bronze_days) + ")")
               .replace("{run_days}", f"(report_date BETWEEN '{since}' AND '{until}' AND ("
                                      + " OR ".join(run_days) + "))")
               .replace("{since}", since)
               .replace("{until}", until))


with DAG(
    dag_id=DAG_ID,
    description="Meta + TikTok + Google Ads per day -> bronze.ads_<platform>_YYYYMMDD -> silver.ads_stag_unified -> gold.fact_*",
    start_date=pendulum.datetime(2026, 11, 29, tz="Asia/Ho_Chi_Minh"),
    schedule="20 7 * * *",       # 07:20 Vietnam time, after yesterday's numbers land (~07:10)
    catchup=False,               # keep the last run only, no backfill by default
    max_active_runs=1,           # the next run waits for this one
    default_args={
        "owner": "big_project_2",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": alert_failure,       # task fails for good -> Discord
    },
    tags=["ads", "bronze", "silver", "gold", "bigquery"],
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
            run_dates[platform] = every_day(dr["since"], dr["until"])
            print(f"{platform}: {len(run_dates[platform])} days, "
                  f"{run_dates[platform][0]} -> {run_dates[platform][-1]}")
        return run_dates

    @task
    def extract_data(platform, run_dates):
        """One platform's API for this run's days -> DataFrame (columns = schemas/ads_bronze.json)."""
        dates = run_dates[platform]
        get_data = EXTRACTIONS[platform]
        return get_data(dates[0], dates[-1])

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
    def check_api(checked, run_dates):
        """Every account and day of the run: spend and impressions from the API's account level
        against the sums in bronze (+ TikTok / Google: rows of the ad-level request against rows in
        bronze). Red on any difference. `checked` is only there so this runs after check_rows.
        Spend: bronze rounds each row to 2 decimals, so up to 0.005 USD per row may differ.
        -> {"meta": {"accounts": 10, "days": 7, "spend": 251234.5, "impressions": 30123456}, ...}
        """
        result, mismatched = {}, []
        for platform, get_totals in TOTALS.items():
            days = run_dates[platform]
            api, api_rows = get_totals(days[0], days[-1])

            sql = (f"SELECT account_id, CAST(report_date AS STRING) AS day, COUNT(*) AS n, "
                   f"SUM(spend) AS spend, SUM(impressions) AS impressions "
                   f"FROM `{PROJECT_ID}.bronze.ads_{platform}_*` "
                   f"WHERE _TABLE_SUFFIX BETWEEN '{days[0].replace('-', '')}' "
                   f"AND '{days[-1].replace('-', '')}' GROUP BY account_id, day")
            job = run_sql(sql, labels={"dag": DAG_ID, "task": "check_api"})
            on_bq = {(x.account_id, x.day): x for x in job.result()}
            on_api = {(a["account_id"], a["report_date"]): a for a in api}

            # every account and day on either side; missing on one side counts as 0
            off = []
            for key in sorted(set(on_api) | set(on_bq)):
                a, b = on_api.get(key), on_bq.get(key)
                api_spend, api_imp = (a["spend"], a["impressions"]) if a else (0, 0)
                bq_spend, bq_imp, n = (float(b.spend or 0), b.impressions or 0, b.n) if b else (0, 0, 0)
                if abs(api_spend - bq_spend) > 0.005 * n + 0.001 or api_imp != bq_imp:
                    off.append(f"{key[0]} {key[1]}: spend {api_spend:.2f} vs {bq_spend:.2f}, "
                               f"impressions {api_imp} vs {bq_imp}")

            # rows per account over the run (TikTok, Google; Meta gives no count)
            if api_rows is not None:
                bq_rows = {}
                for (account, _), b in on_bq.items():
                    bq_rows[account] = bq_rows.get(account, 0) + b.n
                for account in sorted(set(api_rows) | set(bq_rows)):
                    if api_rows.get(account, 0) != bq_rows.get(account, 0):
                        off.append(f"{account}: rows {api_rows.get(account, 0)} vs {bq_rows.get(account, 0)}")

            api_spend = sum(a["spend"] for a in api)
            bq_spend = sum(float(b.spend or 0) for b in on_bq.values())
            rows_note = (f", rows API {sum(api_rows.values()):,} = bronze"
                         if api_rows is not None and not off else "")
            print(f"{platform:<8}{len({k[0] for k in on_api})} accounts x {len(days)} days  "
                  f"spend API {api_spend:,.2f} / bronze {bq_spend:,.2f}  "
                  f"impressions API {sum(a['impressions'] for a in api):,} / "
                  f"bronze {sum(b.impressions or 0 for b in on_bq.values()):,}{rows_note}  "
                  f"{'OK' if not off else 'MISMATCH'}")
            for line in off[:10]:
                print("    " + line)
            if off:
                mismatched.append(platform)
            result[platform] = {"accounts": len({k[0] for k in on_api}), "days": len(days),
                                "spend": round(bq_spend, 2),
                                "impressions": sum(b.impressions or 0 for b in on_bq.values()),
                                "rows_checked": api_rows is not None}

        if mismatched:
            raise ValueError(f"Bronze differs from the API's account totals for: {', '.join(mismatched)}. "
                             f"Clear that platform's extract task (with downstream) to fetch it again.")
        return result

    @task
    def silver_ads(run_dates):
        """This run's days of bronze.ads_* -> MERGE into silver.ads_stag_unified (+ duplicated-key check).
        -> {"meta": {"rows": 4054, "duplicated_keys": 0, "since": "2026-11-23", "until": "2026-12-02"},
            "tiktok": {...}, "google": {...}}
        Only platforms as keys: notify_done loops over every value.
        """
        sql = run_filters((SQL_DIR / "silver_ads_stag_unified.sql").read_text(), run_dates)
        job = run_sql(sql, labels={"dag": DAG_ID, "task": "silver_ads"})
        silver = {}
        for r in job.result():          # the script's last SELECT: this run's days, one row per platform
            print(dict(r))
            silver[r["platform"]] = {"rows": r["rows_"], "duplicated_keys": r["duplicated_keys"],
                                     "since": str(r["since"]), "until": str(r["until"])}  # date -> 'YYYY-MM-DD'
        return silver

    @task
    def gold_ads(run_dates):
        """This run's days of silver -> gold.fact_campaign / fact_adset / fact_ad, replaced in one
        transaction (+ totals check against silver for these days)."""
        sql = run_filters((SQL_DIR / "gold_ads_by_level.sql").read_text(), run_dates)
        job = run_sql(sql, labels={"dag": DAG_ID, "task": "gold_ads"})
        gold = {}
        for r in job.result():          # the script's last SELECT: this run's days, one row per table
            print(dict(r))
            gold[r["table_name"]] = {"rows": r["rows_"], "spend_usd": str(r["spend_usd"]),  # Decimal -> str: exact
                                     "impressions": r["impressions"]}
        return gold

    @task
    def notify_done(checked, api, silver, gold):
        """Runs only when gold_ads passed -> Discord: check_rows' counts per platform, then
        check_api's totals, silver's rows and duplicated keys, then each gold table's totals
        against silver (all for this run's days)."""
        rows = sum(s["rows"] for s in silver.values())
        dups = sum(s["duplicated_keys"] for s in silver.values())
        since = min(s["since"] for s in silver.values())     # 'YYYY-MM-DD' strings sort like dates
        until = max(s["until"] for s in silver.values())
        lines = ["API account totals = bronze (spend / impressions" + (", rows" if any(
                     a["rows_checked"] for a in api.values()) else "") + "):"]
        for platform, a in api.items():
            lines.append(f"- {platform}: {a['accounts']} accounts x {a['days']} days, {a['spend']:,.2f} USD / "
                         f"{a['impressions']:,} impressions" + (", rows OK" if a["rows_checked"] else ""))
        lines += [f"Silver ads_stag_unified (days of this run): {rows:,} rows merged, duplicated keys: {dups}, "
                  f"since {since} -> until {until}",
                  "Gold vs silver, days of this run (spend_usd / impressions):"]
        s = gold["silver.ads_stag_unified"]
        for table, g in gold.items():
            if table.startswith("gold."):
                same = g["spend_usd"] == s["spend_usd"] and g["impressions"] == s["impressions"]
                lines.append(f"- {table}: {g['rows']:,} rows, {g['spend_usd']} USD / "
                             f"{g['impressions']:,} impressions -> {'= silver' if same else 'DIFFERENT from silver'}")
        report_done(DAG_ID, checked, lines)

    # resolve_run_date >> extract_<platform> >> load_<platform> (x3) >> check_rows >> check_api
    #     >> silver_ads >> gold_ads >> notify_done
    # Passing one task's result to the next sets the order. silver_ads and gold_ads only take
    # run_dates, so their order after check_api is set with `>>`.
    run_dates = resolve_run_date()
    loaded = []
    for platform in EXTRACTIONS:
        df = extract_data.override(task_id=f"extract_{platform}")(platform, run_dates)
        loaded.append(load_data.override(task_id=f"load_{platform}")(platform, df))
    checked = check_rows(loaded, run_dates)
    api = check_api(checked, run_dates)
    silver = silver_ads(run_dates)
    gold = gold_ads(run_dates)
    api >> silver >> gold
    notify_done(checked, api, silver, gold)