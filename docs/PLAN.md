# Big Project 2: Progress by level (target: Super Hard)

Architecture, how to run and the checks: see [README.md](../README.md). This file only tracks **what is done and what is still missing** against the assignment.

Legend: ✅ done · ⏳ in progress / waiting for enough days · ❌ not done · ➖ skipped (with a reason)

## 1. Normal

| Requirement | Status | Where |
|---|---|---|
| 3 Ads sources (Meta, TikTok, Google) + all important GA4 events | ✅ | `dags/extract_ads/`, 25 events in `dags/sql/candycrushsaga_event_table.json` |
| Medallion bronze / silver / gold | ✅ | `dags/sql/` |
| Reload the most recent day window + staging + MERGE | ✅ | Each run reloads 7 days (assignment: D-3). Silver ads: temp table + MERGE. Gold: DELETE + INSERT in a transaction |
| Data quality check tasks | ✅ | `check_rows`, `check_api`, the `ASSERT`s in the silver / gold SQL |
| Retry / backoff for the 3 error styles of the 3 APIs | ✅ | `send()` in `dags/extract_ads/common.py` + each platform's own rate limit |
| CI/CD GitHub Actions, SSH into the VM | ✅ | `.github/workflows/ci.yml`, `cd.yml` |
| Daily operations journal + Ads Manager reconciliation | ✅ | `docs/ops_journal.md`, 21/12 → 27/12 |

## 2. Hard

| Requirement | Status | Where |
|---|---|---|
| `cost_monitoring` (BigQuery cost per day / DAG) | ✅ | DAG `ops_monitoring` → `ops.cost_monitoring` |
| Data contract: gold has the numbers before 08:30 | ✅ | DAG `ops_monitoring` (08:30) → `ops.gold_sla`, Discord ❌ if late |
| Discord alerts | ✅ | `dags/notify/discord.py` |
| Second VM: Prometheus + Grafana, dashboards (VM + containers, pipeline + cost), Discord alerts | ✅ | `monitoring/`, VM `monitoring-grafana` (23/12), README section 7 |

## 3. Super Hard

| Requirement | Status | Notes |
|---|---|---|
| Business dashboard + Insight page | ⏳ | Power BI Service, only screenshots + link in the README |
| ROAS D7 cohort, compare revenue of the 2 sources | ➖ | The Ads campaigns and GA4 are different games, they cannot be joined (no CPI per campaign), so the numbers would mean nothing. Explained in the README section "Known limitations" |
| Serving API (bonus) | ❌ | Not required |

## 4. Required at every level (submission evidence)

| Evidence | Status |
|---|---|
| No secrets in the repo's commit history | ✅ |
| 7 days in a row of DAGs succeeding on schedule | ✅ 21/12 → 27/12 |
| 7 days × 3 platforms reconciliation table with Ads Manager | ✅ `docs/ops_journal.md` |
| 7-day operations journal + incident report | ✅ `docs/ops_journal.md` |
| README has a runbook | ✅ README section "Runbook" |
| Hand-drawn architecture diagram (not ASCII) | ❌ After the operations week |
| Screenshots: BigQuery, Airflow grid ≥ 7 days, VM + `docker compose ps`, GitHub Actions, CD + merged PR | ❌ After the operations week |
| Screenshots of the 3 Grafana dashboards + alerts | ❌ Once the monitoring VM exists |
| "Lessons learned" section (5 points) | ❌ After the operations week |
| Unit tests (`tests/unit`) | ❌ Later |

## 5. Remaining work, in order

1. ~~21/12 → 27/12: every day at 09:00, write `docs/ops_journal.md` (check DAGs, reconcile, journal).~~ ✅ 28/12
2. ~~21/12: delete the old `gold.event_*_YYYYMMDD` tables after the Firebase DAG runs green with the new code.~~ ✅ 21/12
3. ~~Monitoring VM: Prometheus + Grafana, 3 dashboards, alerts.~~ ✅ 23/12
4. Power BI Service dashboard + Insight page.
5. After 27/12: architecture diagram, evidence screenshots, 5 lessons, submit the Word file.
