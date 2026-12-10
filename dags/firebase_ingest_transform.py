"""
### firebase_ingest_transform

GA4 / Firebase events of Candy Crush Saga (instructor's project, read only) -> BigQuery
`bronze.events_intraday_YYYYMMDD` -> `silver.flat_event_YYYYMMDD` -> `gold.event_<name>_YYYYMMDD`,
every day at 07:30 (Vietnam time): the source's new table lands at about 07:15 (00:15 UTC).

```
resolve_run_date -> extract_events -> check_rows -> silver_flat_event -> gold_event_tables -> notify_done
```

- **resolve_run_date**: the days to copy = every source day not yet in bronze (first run: all
  of them) + the 7 latest source days, overwritten in case the source changed them.
- **extract_events**: one `CREATE OR REPLACE TABLE ... AS SELECT` per day
  (`sql/bronze.firebase_extract.sql`), reading only that day's source table. Nested columns kept as
  they are, plus `extracted_at`.
- **check_rows**: rows per day, source table against bronze table (table metadata, no query
  cost). Red on any difference.
- **silver_flat_event**: `sql/silver_firebase_flat_event.sql` per day: 1 row = 1 event, every
  param as a column `<event>_<key>` (same as Lab_2's flat_event), one row per user_pseudo_id +
  event_timestamp + event_name (GA4 sometimes sends an event twice). Days = this run's days +
  bronze days not yet in silver. Red (ASSERT in the SQL) when silver's rows + bronze's duplicated
  rows differ from bronze's rows.
- **gold_event_tables**: one table per event of `sql/candycrushsaga_event_table.json` (Lab_2's
  list, 25 events) and day, with that event's columns (add an event there to get its table, past
  days included).
  Red when a table's rows differ from that event's rows in silver.
- **notify_done**: only after gold passes: bronze, silver and gold totals -> Discord. A task that
  fails for good posts its own error to Discord (alert_failure).

**Trigger by hand**: `run_date_from` / `run_date_to` (YYYY-MM-DD, both or neither): copy exactly
the source days in that range.

Nothing is ever written to the instructor's project.
"""
import json
import sys
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Param, task
from google.cloud import bigquery

DAGS = Path(__file__).resolve().parent
sys.path.insert(0, str(DAGS))  # this folder: `common`, `load`, `notify` imports
from common.dates import date_range, every_day, iso  # noqa: E402
from load.load import PROJECT_ID, get_client, run_sql  # noqa: E402
from notify.discord import alert_failure, report_done  # noqa: E402

DAG_ID = "firebase_ingest_transform"
SOURCE = "sound-machine-513207-u6.candycrushsaga"      # instructor's GA4 export: read only
PREFIX = "events_intraday_"
SQL_FILE = DAGS / "sql" / "bronze.firebase_extract.sql"             # bronze: copy 1 day
SILVER_SQL = DAGS / "sql" / "silver_firebase_flat_event.sql"        # silver: flat 1 day
GOLD_EVENTS = DAGS / "sql" / "candycrushsaga_event_table.json"      # gold: Lab_2's events + their columns
EXTRA_COLS = "extracted_at"     # not in Lab_2's column lists: when bronze copied the day
DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"


def day_tables(client, dataset, prefix=PREFIX):
    """Days (YYYYMMDD) of the <prefix>YYYYMMDD tables in a dataset, oldest first.
    e.g. prefix "events_intraday_" (source, bronze) or "flat_event_" (silver)."""
    days = []
    for t in client.list_tables(dataset):
        suffix = t.table_id[len(prefix):]
        if t.table_id.startswith(prefix) and len(suffix) == 8 and suffix.isdigit():
            days.append(suffix)
    return sorted(days)


with DAG(
    dag_id=DAG_ID,
    description="GA4 (instructor, read only) -> bronze.events_intraday_* -> silver.flat_event_* -> gold.event_*",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Ho_Chi_Minh"),
    schedule="30 7 * * *",       # 07:30 Vietnam time, after the source's new table (~07:15)
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "big_project_2",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": alert_failure,       # task fails for good -> Discord
    },
    tags=["firebase", "ga4", "bronze", "silver", "gold", "bigquery"],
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
        """Days to copy, oldest first, as YYYYMMDD.
        Default: date_range's window (latest source day + the 6 before) + days missing in bronze.
        Backfill: the source days between run_date_from and run_date_to.
        """
        client = get_client()
        client.create_dataset(f"{PROJECT_ID}.bronze", exists_ok=True)
        source_days = day_tables(client, SOURCE)
        if not source_days:
            raise ValueError(f"no {PREFIX}* table in {SOURCE}")

        latest = date.fromisoformat(iso(source_days[-1]))        # newest source table = latest date
        since, until = params["run_date_from"], params["run_date_to"]
        dr = date_range("firebase", since, until, end=latest)    # same checks as the ads DAG

        # every_day gives "2026-11-25"; keep the days that have a source table, as "20261125"
        days = [d.replace("-", "") for d in every_day(dr["since"], dr["until"])
                if d.replace("-", "") in source_days]

        if not since and not until:                              # default: also days missing in bronze
            bronze_days = set(day_tables(client, f"{PROJECT_ID}.bronze"))
            missing = [d for d in source_days if d not in bronze_days]
            days = sorted(set(days) | set(missing))
            print(f"source: {len(source_days)} days, bronze: {len(bronze_days)} days, "
                  f"missing in bronze: {len(missing)}")

        if not days:
            raise ValueError(f"no source table between {dr['since']} and {dr['until']}")
        print(f"to copy: {len(days)} days, {iso(days[0])} -> {iso(days[-1])}")
        return days

    @task
    def extract_events(days):
        """One CREATE OR REPLACE TABLE ... AS SELECT per day. Return {day: rows in bronze}."""
        client = get_client()
        sql = SQL_FILE.read_text()
        rows = {}
        for day in days:
            job = run_sql(sql.replace("{day}", day), labels={"dag": DAG_ID, "task": "extract_events"})
            rows[day] = client.get_table(f"{PROJECT_ID}.bronze.{PREFIX}{day}").num_rows
            print(f"bronze.{PREFIX}{day}: {rows[day]:>7,} rows "
                  f"({(job.total_bytes_billed or 0) / 1024**2:.0f} MB billed)")
        return rows

    @task
    def check_rows(rows):
        """Every copied day: rows in the source table against rows in bronze. Red on any difference."""
        client = get_client()
        mismatched = []
        print(f"{'day':<12}{'source rows':>12}{'bronze rows':>13}  result")
        for day, n in rows.items():
            source_rows = client.get_table(f"{SOURCE}.{PREFIX}{day}").num_rows
            ok = source_rows == n
            print(f"{iso(day):<12}{source_rows:>12,}{n:>13,}  {'OK' if ok else 'MISMATCH'}")
            if not ok:
                mismatched.append(iso(day))
        if mismatched:
            raise ValueError(f"Rows in bronze differ from the source for: {', '.join(mismatched)}. "
                             f"Clear extract_events (with downstream) to copy them again.")

        days = sorted(rows)
        return {"firebase": {"rows": sum(rows.values()), "days": len(days),
                             "since": iso(days[0]), "until": iso(days[-1])}}

    @task
    def silver_flat_event(days):
        """bronze.events_intraday_<day> -> silver.flat_event_<day> (one row per user + timestamp + event).
        The SQL's ASSERT checks rows silver + duplicated rows in bronze = rows bronze (red otherwise).
        Days = this run's days + bronze days not yet in silver (first run: all of bronze).
        -> {"days": ["20261125", ...], "rows": 378000, "bronze_rows": 378110, "duplicates": 110}
        """
        client = get_client()
        client.create_dataset(f"{PROJECT_ID}.silver", exists_ok=True)
        bronze_days = day_tables(client, f"{PROJECT_ID}.bronze")
        silver_days = set(day_tables(client, f"{PROJECT_ID}.silver", "flat_event_"))
        missing = [d for d in bronze_days if d not in silver_days]
        todo = sorted(set(days) | set(missing))
        print(f"silver: {len(days)} days of this run + {len(missing)} missing in silver -> {len(todo)} days")

        sql = SILVER_SQL.read_text()
        total, total_bronze, total_dups = 0, 0, 0
        print(f"{'day':<12}{'bronze rows':>12}{'duplicates':>12}{'silver rows':>13}")
        for day in todo:
            # the script's ASSERT fails the task when silver + duplicates != bronze;
            # its last SELECT gives the numbers it compared
            job = run_sql(sql.replace("{day}", day), labels={"dag": DAG_ID, "task": "silver_flat_event"})
            r = list(job.result())[0]
            print(f"{iso(day):<12}{r['bronze_rows']:>12,}{r['duplicates']:>12,}{r['silver_rows']:>13,}")
            total += r["silver_rows"]
            total_bronze += r["bronze_rows"]
            total_dups += r["duplicates"]
        return {"days": todo, "rows": total, "bronze_rows": total_bronze, "duplicates": total_dups}

    @task
    def gold_event_tables(silver):
        """silver.flat_event_<day> -> gold.event_<name>_<day>, one table per event of
        sql/candycrushsaga_event_table.json, then rows of each table = that event's rows in silver.
        Tables are created one by one; a retry only redoes the tables still missing.
        Days = silver's days + silver days missing a gold table (e.g. an event just added to the JSON).
        -> {"first_open": 294, "session_start": 3108, ...}  (rows over these days)
        """
        client = get_client()
        client.create_dataset(f"{PROJECT_ID}.gold", exists_ok=True)
        events = json.loads(GOLD_EVENTS.read_text())
        names = [e["event_name"] for e in events]
        gold_tables = {t.table_id for t in client.list_tables(f"{PROJECT_ID}.gold")}
        silver_days = day_tables(client, f"{PROJECT_ID}.silver", "flat_event_")
        missing = [d for d in silver_days if any(f"event_{n}_{d}" not in gold_tables for n in names)]
        todo = sorted(set(silver["days"]) | set(missing))
        print(f"gold: {len(silver['days'])} days from silver + {len(missing)} missing in gold "
              f"-> {len(todo)} days x {len(names)} events")

        rows, mismatched = {n: 0 for n in names}, []
        in_list = ", ".join(f"'{n}'" for n in names)
        job_config = bigquery.QueryJobConfig(labels={"dag": DAG_ID, "task": "gold_event_tables"})
        for day in todo:
            source = f"{PROJECT_ID}.silver.flat_event_{day}"
            for e in events:            # one CREATE per event, each waited for
                sql = f"""
                    CREATE OR REPLACE TABLE `{PROJECT_ID}.gold.event_{e['event_name']}_{day}` AS
                    SELECT {e['v_tar_transformed_cols']}, {EXTRA_COLS}
                    FROM `{source}`
                    WHERE event_name = '{e['event_name']}'
                """
                client.query(sql, job_config=job_config).result()

            # check: rows per event in silver (reads only event_name) = rows of each gold table
            job = run_sql(f"SELECT event_name, COUNT(*) AS n FROM `{source}` "
                          f"WHERE event_name IN ({in_list}) GROUP BY event_name",
                          labels={"dag": DAG_ID, "task": "gold_event_tables"})
            in_silver = {r["event_name"]: r["n"] for r in job.result()}
            off = []
            for n in names:
                in_gold = client.get_table(f"{PROJECT_ID}.gold.event_{n}_{day}").num_rows
                rows[n] += in_gold
                if in_gold != in_silver.get(n, 0):
                    off.append(f"{n} {in_gold} != {in_silver.get(n, 0)}")
            print(f"{iso(day)}  " + ", ".join(f"{n} {in_silver.get(n, 0):,}" for n in names)
                  + f"  {'OK' if not off else 'MISMATCH ' + '; '.join(off)}")
            if off:
                mismatched.append(iso(day))
        if mismatched:
            raise ValueError(f"gold.event_* rows differ from silver for: {', '.join(mismatched)}")
        return rows

    @task
    def notify_done(checked, silver, gold):
        """Runs only when gold passed -> Discord: bronze (check_rows), silver and gold totals.
        Rows per event and day are in gold_event_tables' log."""
        lines = [f"Silver flat_event: {len(silver['days'])} days, {silver['rows']:,} rows "
                 f"= bronze {silver['bronze_rows']:,} - {silver['duplicates']:,} duplicates",
                 f"Gold: {len(gold)} event tables, {sum(gold.values()):,} rows (each event = silver)"]
        report_done(DAG_ID, checked, lines)

    # resolve_run_date >> extract_events >> check_rows >> silver_flat_event >> gold_event_tables >> notify_done
    run_dates = resolve_run_date()
    rows = extract_events(run_dates)
    checked = check_rows(rows)
    silver = silver_flat_event(run_dates)
    checked >> silver                    # silver waits for check_rows (it takes no result from it)
    gold = gold_event_tables(silver)
    notify_done(checked, silver, gold)

