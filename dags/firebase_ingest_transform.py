"""
### firebase_ingest_transform

GA4 / Firebase events of Candy Crush Saga (instructor's project, read only) -> BigQuery
`bronze.events_intraday_YYYYMMDD` -> `silver.flat_event_YYYYMMDD` -> `gold.event_<name>` (partitioned),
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
  list, 25 events), `gold.event_<name>`, partitioned by `table_date` (the day of the source table,
  so one partition = one bronze / silver table) and clustered by user_pseudo_id. Per event, one
  transaction replaces this run's days (DELETE + INSERT from `silver.flat_event_*`). 25 tables
  whatever the number of days, so a query (e.g. Power BI) reads 1 table per event, not 1 per day.
  An event with no table yet (just added to the JSON, or dropped to change its columns) gets every
  silver day. Red when an event's rows per day differ from silver.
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
        sql = SQL_FILE.read_text().replace("{project}", PROJECT_ID).replace("{source}", SOURCE)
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

        sql = SILVER_SQL.read_text().replace("{project}", PROJECT_ID)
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
        """silver.flat_event_<day> -> gold.event_<name>, one table per event of
        sql/candycrushsaga_event_table.json, partitioned by table_date (= the silver table's day).
        Per event, one script: DELETE these days + INSERT them from silver, in a transaction, so a
        retry or a rerun replaces the same days and never adds them twice.
        Days = silver's days of this run; an event with no gold table yet gets every silver day.
        Columns of an event changed in the JSON -> drop gold.event_<name>, the next run rebuilds it.
        Check: rows per event and day in gold = that event's rows in silver.
        -> {"first_open": 294, "session_start": 3108, ...}  (rows over these days)
        """
        client = get_client()
        client.create_dataset(f"{PROJECT_ID}.gold", exists_ok=True)
        events = json.loads(GOLD_EVENTS.read_text())
        names = [e["event_name"] for e in events]
        gold_tables = {t.table_id for t in client.list_tables(f"{PROJECT_ID}.gold")}
        new = [n for n in names if f"event_{n}" not in gold_tables]
        silver_days = day_tables(client, f"{PROJECT_ID}.silver", "flat_event_") if new else []
        all_days = sorted(set(silver["days"]) | set(silver_days))
        print(f"gold: {len(silver['days'])} days from silver x {len(names)} events"
              + (f"; no table yet for {new}: every silver day ({len(silver_days)})" if new else ""))

        # rows per event and day in silver (reads only event_name), to check gold against
        in_days = ", ".join(f"'{d}'" for d in all_days)
        in_names = ", ".join(f"'{n}'" for n in names)
        job = run_sql(f"SELECT _TABLE_SUFFIX AS day, event_name, COUNT(*) AS n "
                      f"FROM `{PROJECT_ID}.silver.flat_event_*` "
                      f"WHERE _TABLE_SUFFIX IN ({in_days}) AND event_name IN ({in_names}) "
                      f"GROUP BY day, event_name",
                      labels={"dag": DAG_ID, "task": "gold_event_tables"})
        in_silver = {(r["day"], r["event_name"]): r["n"] for r in job.result()}

        rows, mismatched = {}, []
        for e in events:
            n = e["event_name"]
            days = all_days if n in new else sorted(silver["days"])
            table = f"{PROJECT_ID}.gold.event_{n}"
            cols = f"{e['v_tar_transformed_cols']}, {EXTRA_COLS}"
            dates = ", ".join(f"'{iso(d)}'" for d in days)
            suffixes = ", ".join(f"'{d}'" for d in days)
            sql = f"""
                -- first run only: an empty table with this event's columns
                CREATE TABLE IF NOT EXISTS `{table}`
                PARTITION BY table_date
                CLUSTER BY user_pseudo_id
                AS SELECT {cols}, DATE '{iso(days[0])}' AS table_date
                FROM `{PROJECT_ID}.silver.flat_event_{days[0]}` WHERE FALSE;

                -- replace these days: any error -> nothing is changed
                BEGIN TRANSACTION;
                DELETE FROM `{table}` WHERE table_date IN ({dates});
                INSERT INTO `{table}`
                SELECT {cols}, PARSE_DATE('%Y%m%d', _TABLE_SUFFIX) AS table_date
                FROM `{PROJECT_ID}.silver.flat_event_*`
                WHERE _TABLE_SUFFIX IN ({suffixes}) AND event_name = '{n}';
                COMMIT TRANSACTION;

                -- result: rows per day now in gold
                SELECT FORMAT_DATE('%Y%m%d', table_date) AS day, COUNT(*) AS n
                FROM `{table}` WHERE table_date IN ({dates}) GROUP BY day
            """
            job = run_sql(sql, labels={"dag": DAG_ID, "task": "gold_event_tables"})
            in_gold = {r["day"]: r["n"] for r in job.result()}
            off = [f"{iso(d)} {in_gold.get(d, 0)} != {in_silver.get((d, n), 0)}"
                   for d in days if in_gold.get(d, 0) != in_silver.get((d, n), 0)]
            rows[n] = sum(in_gold.values())
            print(f"gold.event_{n:<28}{len(days):>3} days {rows[n]:>9,} rows  "
                  f"{'= silver' if not off else 'MISMATCH ' + '; '.join(off[:5])}")
            if off:
                mismatched.append(n)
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

