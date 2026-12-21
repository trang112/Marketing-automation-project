"""
### ops_monitoring

Every day at 08:30 (Vietnam time), after the ads (07:20) and Firebase (07:30) DAGs:

```
cost_monitoring ─┐
gold_sla ────────┴─> notify_done
```

- **cost_monitoring**: `sql/ops_cost_monitoring.sql`: BigQuery GB billed and cost per day x DAG x
  task for the last 7 days (from the service account's job history, labels `dag` / `task`) ->
  `ops.cost_monitoring`. Over 30 GB yesterday (1 TB free per month / 31 days) -> ⚠️ in the message.
- **gold_sla**: data contract "gold has the latest day of every source before 08:30". Latest day
  of the source (ads: `/health` of each platform; Firebase: newest GA4 source table) against the
  latest day in gold (`gold.fact_ad` per platform, `gold.event_session_start`) -> `ops.gold_sla`.
  Red (Discord ❌) when gold is behind. No retry: after 08:30 the contract is missed anyway.
- **notify_done**: Discord ✅ with the contract and yesterday's cost.

Needs the role "BigQuery Resource Viewer" on the service account (to read its job history).
"""
import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import DAG, task

DAGS = Path(__file__).resolve().parent
sys.path.insert(0, str(DAGS))  # this folder: `common`, `extract_ads`, `load`, `notify` imports
from common.dates import iso  # noqa: E402
from extract_ads.common import check_latest_date  # noqa: E402
from load.load import PROJECT_ID, get_client, run_sql  # noqa: E402
from notify.discord import alert_failure, send_discord  # noqa: E402

DAG_ID = "ops_monitoring"
COST_SQL = DAGS / "sql" / "ops_cost_monitoring.sql"
DAILY_GB_ALERT = 30                                    # 1 TB free per month / 31 days
ADS_PLATFORMS = ["meta", "tiktok", "google"]
GA4_SOURCE = "sound-machine-513207-u6.candycrushsaga"  # instructor's GA4 export, read only (as in firebase_ingest_transform)
GA4_PREFIX = "events_intraday_"


with DAG(
    dag_id=DAG_ID,
    description="BigQuery cost per DAG -> ops.cost_monitoring; gold has every source's latest day by 08:30 -> ops.gold_sla",
    start_date=pendulum.datetime(2026, 12, 21, tz="Asia/Ho_Chi_Minh"),
    schedule="30 8 * * *",       # 08:30 Vietnam time: the data contract's deadline
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "big_project_2",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=30),
        "on_failure_callback": alert_failure,       # task fails for good -> Discord
    },
    tags=["ops", "monitoring", "bigquery"],
    doc_md=__doc__,
) as dag:

    @task
    def cost_monitoring():
        """Last 7 days of BigQuery cost -> ops.cost_monitoring. Return yesterday's total and per DAG:
        {"gb": 2.6, "usd": 0.016, "by_dag": {"firebase_ingest_transform": 2.4, ...}}
        """
        get_client().create_dataset(f"{PROJECT_ID}.ops", exists_ok=True)
        sql = COST_SQL.read_text().replace("{project}", PROJECT_ID)
        job = run_sql(sql, labels={"dag": DAG_ID, "task": "cost_monitoring"})
        by_dag = {r["dag"]: r["gb_billed"] for r in job.result()}   # the script's last SELECT
        cost = {"gb": round(sum(by_dag.values()), 3),
                "usd": round(sum(by_dag.values()) / 1024 * 6.25, 4),
                "by_dag": by_dag}
        print(f"yesterday: {cost['gb']} GB billed (~{cost['usd']} USD); per DAG: {by_dag}")
        return cost

    @task(retries=0)
    def gold_sla():
        """Data contract: gold holds each source's latest day. Writes today's check to ops.gold_sla.
        Red when a source is behind. -> {"meta": {"expected": "2026-12-20", "gold": "2026-12-20", "ok": True}, ...}
        """
        client = get_client()
        client.create_dataset(f"{PROJECT_ID}.ops", exists_ok=True)

        # latest day each source has
        expected = {p: check_latest_date(p).isoformat() for p in ADS_PLATFORMS}
        ga4_days = [t.table_id[len(GA4_PREFIX):] for t in client.list_tables(GA4_SOURCE)
                    if t.table_id.startswith(GA4_PREFIX)]
        expected["firebase"] = iso(max(ga4_days))

        # latest day in gold (only the last 14 days are read)
        job = run_sql(f"""
            SELECT platform AS source, MAX(report_date) AS gold_date
            FROM `{PROJECT_ID}.gold.fact_ad`
            WHERE report_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 14 DAY)
            GROUP BY platform
            UNION ALL
            SELECT 'firebase', MAX(table_date)
            FROM `{PROJECT_ID}.gold.event_session_start`
            WHERE table_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 14 DAY)
        """, labels={"dag": DAG_ID, "task": "gold_sla"})
        in_gold = {r["source"]: str(r["gold_date"]) for r in job.result()}

        sla = {}
        for source, day in expected.items():
            gold = in_gold.get(source, "None")
            # 'YYYY-MM-DD' strings sort like dates; "None" (no row in gold) is never OK
            sla[source] = {"expected": day, "gold": gold, "ok": gold != "None" and gold >= day}
            print(f"{source:<10} source {day}  gold {gold}  {'OK' if sla[source]['ok'] else 'LATE'}")

        # today's check -> ops.gold_sla, one row per source. Each row is a SQL tuple, e.g.
        #   (CURRENT_DATE('Asia/Ho_Chi_Minh'), 'meta', DATE '2026-12-20', DATE '2026-12-20', TRUE, CURRENT_TIMESTAMP())
        # Then one script: create the table the first time, delete today's rows (a rerun replaces
        # them instead of adding them twice), insert the 4 new rows.
        rows = []
        for source, v in sla.items():
            gold_date = "NULL" if v["gold"] == "None" else f"DATE '{v['gold']}'"
            rows.append(f"(CURRENT_DATE('Asia/Ho_Chi_Minh'), '{source}', DATE '{v['expected']}', "
                        f"{gold_date}, {str(v['ok']).upper()}, CURRENT_TIMESTAMP())")
        values = ",\n".join(rows)
        run_sql(f"""
            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.ops.gold_sla` (
                check_date DATE, source STRING, expected_date DATE, gold_date DATE,
                on_time BOOL, checked_at TIMESTAMP)
            PARTITION BY check_date;
            DELETE FROM `{PROJECT_ID}.ops.gold_sla` WHERE check_date = CURRENT_DATE('Asia/Ho_Chi_Minh');
            INSERT INTO `{PROJECT_ID}.ops.gold_sla` VALUES
            {values};
        """, labels={"dag": DAG_ID, "task": "gold_sla"})

        late = [f"{s} (gold {v['gold']}, source {v['expected']})" for s, v in sla.items() if not v["ok"]]
        if late:
            raise ValueError(f"Data contract missed at 08:30: gold is behind for {', '.join(late)}. "
                             f"See the Runbook in README.")
        return sla

    @task
    def notify_done(cost, sla):
        """Runs only when gold_sla passed -> Discord: the contract per source + yesterday's cost."""
        lines = [f":white_check_mark: {DAG_ID} done",
                 "Data contract 08:30: gold = latest source day -> "
                 + ", ".join(f"{s} {v['gold']}" for s, v in sla.items()),
                 f"BigQuery yesterday: {cost['gb']} GB billed (~{cost['usd']} USD) -> "
                 + ", ".join(f"{d} {gb} GB" for d, gb in cost["by_dag"].items())]
        if cost["gb"] > DAILY_GB_ALERT:
            lines.append(f":warning: over {DAILY_GB_ALERT} GB in a day: see ops.cost_monitoring")
        send_discord("\n".join(lines))

    # cost_monitoring and gold_sla run side by side (a cost error never hides a missed contract);
    # notify_done waits for both
    notify_done(cost_monitoring(), gold_sla())
