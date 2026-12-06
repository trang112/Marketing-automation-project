"""Discord messages for the DAGs (same idea as marketing_automation's common.py).

- send_discord(message): post 1 message to the channel of DISCORD_WEBHOOKS (.env).
- alert_failure(context): on_failure_callback -> ":x: <dag> / <task> failed" + the error.
- report_done(dag_id, checked, extra): ":white_check_mark: <dag> done" + check_rows' rows and days per
  platform + any extra lines (e.g. silver / gold checks).

A Discord error never fails the task: it is only printed in the task log.
"""
import os
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[2] / ".env")     # reads DISCORD_WEBHOOKS into os.environ


def send_discord(message):
    """Send 1 message to the Discord channel. An error is only printed; the task does not fail."""
    url = os.getenv("DISCORD_WEBHOOKS")
    if not url:
        print("no DISCORD_WEBHOOKS in .env -- add that line to get messages")
        return
    try:
        requests.post(url, json={"content": message[:2000]}, timeout=10).raise_for_status()  # Discord max 2000 chars
    except Exception as e:
        print(f"Discord send failed: {e}")


def alert_failure(context):
    """Airflow calls this when a task fails for good (retries spent)."""
    ti = context["ti"]
    send_discord(f":x: {ti.dag_id} / {ti.task_id} failed\n{context.get('exception')}")


def report_done(dag_id, checked, extra=None):
    """Message when a DAG finishes, built from check_rows' result:
    {"meta": {"rows": 577, "days": 1, "since": "2026-11-28", "until": "2026-11-28"}, ...}
    extra: more lines added at the end (list of strings), e.g. the silver / gold checks.
    """
    lines = [f":white_check_mark: {dag_id} done (check_rows OK: BigQuery = API)"]
    for platform, c in checked.items():
        lines.append(f"- {platform}: {c['rows']} rows, {c['days']} days ({c['since']} -> {c['until']})")
    lines += extra or []
    send_discord("\n".join(lines))


if __name__ == "__main__":
    # Test from dags/: python3 -m notify.discord
    send_discord(":test_tube: Big Project 2: Discord webhook test")
    print("sent (check the Discord channel)")
