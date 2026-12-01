"""
### firebase_ingest

GA4 / Firebase events of Candy Crush Saga (instructor's project, read only) -> BigQuery
`bronze.events_intraday_YYYYMMDD`, every day at 07:30 (Vietnam time): the source's new table
lands at about 07:15 (00:15 UTC).

```
resolve_run_date -> extract_events -> check_rows -> notify_done
```

- **resolve_run_date**: the days to copy = every source day not yet in bronze (first run: all
  of them) + the 7 latest source days, overwritten in case the source changed them.
- **extract_events**: one `CREATE OR REPLACE TABLE ... AS SELECT` per day
  (`sql/firebase_extract.sql`), reading only that day's source table. Nested columns kept as
  they are, plus `extracted_at`.
- **check_rows**: rows per day, source table against bronze table (table metadata, no query
  cost). Red on any difference.
- **notify_done**: only after check_rows passes: rows and days -> Discord. A task that fails for
  good posts its own error to Discord (alert_failure).

**Trigger by hand**: `run_date_from` / `run_date_to` (YYYY-MM-DD, both or neither): copy exactly
the source days in that range.

Nothing is ever written to the instructor's project.
"""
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

DAG_ID = "firebase_ingest"
SOURCE = "sound-machine-513207-u6.candycrushsaga"      # instructor's GA4 export: read only
PREFIX = "events_intraday_"
SQL_FILE = DAGS / "sql" / "firebase_extract.sql"
DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"


def day_tables(client, dataset):
    """Days (YYYYMMDD) of the events_intraday_YYYYMMDD tables in a dataset, oldest first."""
    days = []
    for t in client.list_tables(dataset):
        suffix = t.table_id[len(PREFIX):]
        if t.table_id.startswith(PREFIX) and len(suffix) == 8 and suffix.isdigit():
            days.append(suffix)
    return sorted(days)


with DAG(
    dag_id=DAG_ID,
    description="GA4 events_intraday_* (instructor, read only) -> bronze.events_intraday_YYYYMMDD",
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
    tags=["firebase", "ga4", "bronze", "bigquery"],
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
    def notify_done(checked):
        """Runs only when check_rows passed: its counts -> Discord."""
        report_done(DAG_ID, checked)

    # resolve_run_date >> extract_events >> check_rows >> notify_done
    run_dates = resolve_run_date()
    rows = extract_events(run_dates)
    checked = check_rows(rows)
    notify_done(checked)

