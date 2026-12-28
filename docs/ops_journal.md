# 7-day operations journal (21/12 → 27/12/2026)

Every day at **09:00** (after the 3 DAGs have run: ads 07:20, Firebase 07:30, ops_monitoring 08:30), do 3 things:

1. **Check the DAGs**: Airflow UI (grid view) and the Discord channel. Write down the state of each DAG. If there was a manual trigger, write down why.
2. **Reconcile with Ads Manager** (https://ads-manager.huydata.com): compare `gold.fact_ad` with Ads Manager for the **latest report date** of each platform (the `until` date in the ads DAG's Discord message).
3. **Write the journal**: what was seen, what was learned. If there was an incident, write an incident report (template at the end of this file) and add a row to the "Runbook" section of the README if it is a new error.

## How to reconcile

- In Ads Manager: open each platform's page, set the date range = that report date, **Data as reported on = today** (the day the DAG fetched the numbers), click **Copy totals**.
- `spend`, `impressions`, `clicks` are final as soon as the report date is available, so they **must be exactly equal**.
- `installs`, `purchases` keep growing for 3 days (attribution window). With "Data as reported on" = the day the DAG ran, they must match too. If they differ, check the selected dates again before treating it as an incident.
- Get the gold numbers with the SQL below (BigQuery console, change the date):

```sql
SELECT platform,
       SUM(spend_usd)   AS spend_usd,
       SUM(impressions) AS impressions,
       SUM(clicks)      AS clicks,
       SUM(installs)    AS installs,
       SUM(purchases)   AS purchases
FROM `potent-cedar-502509-i1.gold.fact_ad`
WHERE report_date = '2026-12-20'          -- report date to reconcile
GROUP BY platform
ORDER BY platform;
```

To compare per account, add `account_id` to `SELECT` and `GROUP BY`.

---

## Day 1: 21/12/2026 (Monday)

**DAG status**

| DAG | Status | Run time | Notes |
|---|---|---|---|
| ads_combined_ingest_transform (run 1) | ✅ success | 06:00:01 → 06:02:13 | Old 06:00 schedule. The API did not have 20/12 yet, so the report date only went up to 19/12 |
| ads_combined_ingest_transform (run 2) | ✅ success (1 retry) | 08:38:26 → 08:50:32 | The 07:20 run of the new schedule, created late because the new code reached the VM at 08:38. Report date 14/12 → 20/12. See INC-01 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:33 | Ran on schedule, 6/6 tasks succeeded on the first try. Days 15/12 → 21/12 |
| ops_monitoring | ✅ success | 10:45:15 → 10:45:53 | The 08:30 run, late because the new DAG was still paused; it was only unpaused at 10:45 |

Airflow records all 4 runs as `scheduled`, there is no `manual` run.

**Ads Manager reconciliation** (report date: 20/12, Data as reported on: 21/12)

| Platform | Metrics | Ads Manager | gold.fact_ad | Difference |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 22,174.72 / 3,450,793 / 22,942 / 5,259 / 234 | 22,174.72 / 3,450,793 / 22,942 / 5,259 / 234 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 13,784.35 / 3,382,351 / 18,050 / 3,151 / 129 | 13,784.35 / 3,382,351 / 18,050 / 3,151 / 129 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 14,322.54 / 3,165,954 / 26,565 / 3,885 / 146 | 14,322.54 / 3,165,954 / 26,565 / 3,885 / 146 | 0 / 0 / 0 / 0 / 0 |

The gold numbers above are as of 12:00 on 21/12, read back with BigQuery time travel (`FOR SYSTEM_TIME AS OF`), because the 22/12 run had already updated installs and purchases.

**Journal**:

- **Ads (run 2)**: row counts API = bronze = silver = gold (Meta 4,033, TikTok 3,066, Google 2,611), no duplicate keys. Total 7-day spend from the API is 311,711.30 USD, exactly equal to gold; impressions match too (62,348,288).
- **Firebase**: bronze matches the source on all 7 days. Silver dropped 109 GA4 events that were sent twice (8 on 15/12, 20 on 16/12, 81 on 20/12).
- **Data contract 08:30**: Firebase was on time, **ads was late**. At 08:30 gold ads only went up to 19/12; 20/12 arrived at about 08:50. The `ops.gold_sla` table still records `on_time = true` for this day because it checked at 10:45.
- **BigQuery cost**: 4.62 GB (Firebase 3.61, ads 0.65 because it ran twice, unlabelled jobs 0.27, ops 0.09), under the 30 GB/day threshold.
- **Attribution window**: from 21/12 to 22/12, installs for report date 20/12 went up (Meta 5,259 → 5,660), while spend, impressions and clicks stayed the same, as designed.
- **Lesson learned**: a green DAG is not necessarily on time. Check both the run time and the latest report date in gold.

**Incident**: [INC-01](#inc-01-gold-ads-missed-the-0830-deadline-because-of-a-deploy-21122026)

---

## Day 2: 22/12/2026 (Tuesday)

**DAG status**

| DAG | Status | Run time | Notes |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:00 → 07:21:52 | Ran on schedule, 12/12 tasks succeeded on the first try. Report date 15/12 → 21/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:57 | Ran on schedule, 6/6 tasks succeeded on the first try. Days 16/12 → 22/12 |
| ops_monitoring | ✅ success | 08:30:00 → 08:30:15 | Ran on schedule, 3/3 tasks succeeded on the first try. Gold has the latest day of all 4 sources |

No manual trigger, no retry.

**Ads Manager reconciliation** (report date: 21/12, Data as reported on: 22/12)

| Platform | Metrics | Ads Manager | gold.fact_ad | Difference |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 17,790.83 / 2,795,783 / 18,774 / 4,352 / 180 | 17,790.83 / 2,795,783 / 18,774 / 4,352 / 180 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 11,280.16 / 2,774,860 / 14,892 / 2,578 / 95 | 11,280.16 / 2,774,860 / 14,892 / 2,578 / 95 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 12,106.25 / 2,617,527 / 22,251 / 3,219 / 121 | 12,106.25 / 2,617,527 / 22,251 / 3,219 / 121 | 0 / 0 / 0 / 0 / 0 |

The gold numbers above were taken at 05:50 on 23/12, before the 07:20 run, so they are still the numbers of the 22/12 run.

**Journal**:

- **Ads**: row counts API = bronze = silver = gold (Meta 4,031, TikTok 3,066, Google 2,611), no duplicate keys. Total 7-day spend from the API is 311,268.05 USD, exactly equal to gold; impressions match too (62,277,333).
- **Firebase**: bronze matches the source on all 7 days. Silver dropped 109 GA4 events that were sent twice (20 on 16/12, 81 on 20/12, 8 on 22/12). 25 gold tables match silver.
- **BigQuery cost**: 3.98 GB on 22/12 (Firebase 3.59, ads 0.32, ops 0.07), under the 30 GB/day alert threshold.
- **Spend on 21/12 dropped compared with 20/12**: Meta -19.8%, TikTok -18.2%, Google -15.5%. This is the Sunday → Monday pattern: the 3 previous weeks also dropped 14–21%, and all 30 accounts have numbers. No data is missing.
- **Infrastructure**: created a second VM (`monitoring-grafana`) for Prometheus + Grafana. This VM reads BigQuery with the service account attached to the machine, no key file needed. Docker is not installed yet. The Airflow VM was not touched.
- **Lesson learned**: when spend drops sharply, compare with the same weekday of previous weeks, not only with yesterday.

**Incident**: none

---

## Day 3: 23/12/2026 (Wednesday)

**DAG status**

| DAG | Status | Run time | Notes |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:00 → 07:22:01 | Ran on schedule, 12/12 tasks succeeded on the first try. Report date 16/12 → 22/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:54 | Ran on schedule, 6/6 tasks succeeded on the first try. Days 17/12 → 23/12 |
| ops_monitoring | ✅ success | 08:30:00 → 08:30:22 | Ran on schedule, 3/3 tasks succeeded on the first try. Gold has the latest day of all 4 sources |

No manual trigger, no retry.

**Ads Manager reconciliation** (report date: 22/12, Data as reported on: 23/12)

| Platform | Metrics | Ads Manager | gold.fact_ad | Difference |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 17,705.54 / 2,780,537 / 18,626 / 4,280 / 161 | 17,705.54 / 2,780,537 / 18,626 / 4,280 / 161 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 11,135.08 / 2,720,813 / 14,489 / 2,540 / 96 | 11,135.08 / 2,720,813 / 14,489 / 2,540 / 96 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 12,132.85 / 2,654,220 / 22,390 / 3,172 / 130 | 12,132.85 / 2,654,220 / 22,390 / 3,172 / 130 | 0 / 0 / 0 / 0 / 0 |

The gold numbers above were taken at 09:46 on 23/12, after the 07:20 run.

**Journal**:

- **Ads**: row counts API = bronze = silver = gold (Meta 4,029, TikTok 3,066, Google 2,611), no duplicate keys. Total 7-day spend from the API is 310,582.98 USD, exactly equal to gold; impressions match too (62,157,307).
- **Spend on 22/12 almost unchanged from 21/12**: Meta -0.5%, TikTok -1.3%, Google +0.2%.
- **Firebase**: bronze matches the source on all 7 days. Silver dropped 107 GA4 events that were sent twice (81 on 20/12, 8 on 22/12, 18 on 23/12). 25 gold tables match silver.
- **BigQuery cost** (up to 09:46): the 3 DAGs used 3.94 GB (Firebase 3.55, ads 0.32, ops 0.07), under the 30 GB/day threshold. Grafana used another 0.52 GB while the dashboards were being built. This part is not in `ops.cost_monitoring`, because that table only counts jobs of the service account that runs the pipeline.
- **Infrastructure**: Prometheus + Grafana run on VM2, 2 exporters (node-exporter, cAdvisor) run on VM1, all 3 targets are UP. There are 2 dashboards (VM & Containers, Pipeline & BigQuery cost) and 5 alert rules that send to a separate Discord channel.
- **Deploy**: the monitoring PR was merged at 09:30, after the 3 DAGs had finished. CD recreated the Airflow containers at about 09:33; after that all 7 containers were healthy.
- **Alert rule bug**: the "Airflow container stopped" rule counted wrong during a deploy (8, then 12–13 instead of 7), so it could hide a container that had really died. Fixed on the `fix-airflow-container-alert` branch and merged the same morning (23/12). Since then VM2 runs the new rule, which always counts exactly 7 containers, even during a deploy.
- **Lesson learned**: alerts must also be checked against real data, especially during a deploy. A silent alert does not necessarily mean everything is fine.

**Incident**: none

---

## Day 4: 24/12/2026 (Thursday)

**DAG status**

| DAG | Status | Run time | Notes |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:01 → 07:22:07 | Ran on schedule, 12/12 tasks succeeded on the first try. Report date 17/12 → 23/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:25 | Ran on schedule, 6/6 tasks succeeded on the first try. Days 18/12 → 24/12 |
| ops_monitoring | ✅ success | 08:30:00 → 08:30:16 | Ran on schedule, 3/3 tasks succeeded on the first try. Gold has the latest day of all 4 sources |

No manual trigger, no retry.

**Ads Manager reconciliation** (report date: 23/12, Data as reported on: 24/12)

| Platform | Metrics | Ads Manager | gold.fact_ad | Difference |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 18,305.20 / 2,846,605 / 19,042 / 4,374 / 202 | 18,305.20 / 2,846,605 / 19,042 / 4,374 / 202 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 11,297.04 / 2,806,561 / 15,041 / 2,629 / 118 | 11,297.04 / 2,806,561 / 15,041 / 2,629 / 118 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 11,805.12 / 2,574,712 / 21,800 / 3,184 / 115 | 11,805.12 / 2,574,712 / 21,800 / 3,184 / 115 | 0 / 0 / 0 / 0 / 0 |

The gold numbers above are as of 09:00 on 24/12, read back with BigQuery time travel (`FOR SYSTEM_TIME AS OF`), because later runs have already updated installs and purchases.

**Journal**:

- **Ads**: row counts API = bronze = silver = gold (Meta 4,027, TikTok 3,066, Google 2,611), no duplicate keys. Total 7-day spend from the API is 309,762.38 USD, exactly equal to gold; impressions match too (61,803,458).
- **Spend on 23/12 compared with 22/12**: Meta +3.4%, TikTok +1.5%, Google -2.7%. Compared with the same Wednesday last week (16/12) the difference is under 6%.
- **Firebase**: bronze matches the source on all 7 days. Silver dropped 107 GA4 events that were sent twice (81 on 20/12, 8 on 22/12, 18 on 23/12). 25 gold tables match silver.
- **BigQuery cost**: 3.89 GB on 24/12 (Firebase 3.50, ads 0.32, ops 0.07), under the 30 GB/day threshold. Grafana used another 0.15 GB (24 queries, mostly the gold SLA alert rule that runs every hour).
- **Grafana**: no alerts. The 3 targets were always UP, the 7 Airflow containers were always running, VM1 disk peaked at 29.9%.
- **VM1 RAM had one point at 82% at 08:00**: it lasted under 30 seconds (5 minutes before and after it was about 34%). No DAG was running at that time. The RAM of all containers stayed at about 2.1 GB; only the machine's RAM jumped from 3.0 to 6.8 GB and then came back. The kernel log at that exact minute has a `virtio_balloon` line: Google Cloud temporarily took back memory from the VM (memory balloon). The "VM1 RAM high" rule needs more than 90% for 10 minutes, so it did not fire, as intended.
- **Lesson learned**: when an odd point shows up in Grafana, check how long it lasted and what the machine was doing at that moment (DAGs, containers, system log) before calling it an error.

**Incident**: none

---

## Day 5: 25/12/2026 (Friday)

**DAG status**

| DAG | Status | Run time | Notes |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:00 → 07:21:47 | Ran on schedule, 12/12 tasks succeeded on the first try. Report date 18/12 → 24/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:29 | Ran on schedule, 6/6 tasks succeeded on the first try. Days 19/12 → 25/12 |
| ops_monitoring | ✅ success | 08:30:00 → 08:30:15 | Ran on schedule, 3/3 tasks succeeded on the first try. Gold has the latest day of all 4 sources |

No manual trigger, no retry.

**Ads Manager reconciliation** (report date: 24/12, Data as reported on: 25/12)

| Platform | Metrics | Ads Manager | gold.fact_ad | Difference |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 19,234.90 / 3,032,278 / 20,290 / 4,604 / 194 | 19,234.90 / 3,032,278 / 20,290 / 4,604 / 194 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 12,280.33 / 3,012,378 / 15,994 / 2,803 / 108 | 12,280.33 / 3,012,378 / 15,994 / 2,803 / 108 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 12,507.88 / 2,726,046 / 22,863 / 3,280 / 120 | 12,507.88 / 2,726,046 / 22,863 / 3,280 / 120 | 0 / 0 / 0 / 0 / 0 |

The gold numbers above are as of 09:00 on 25/12 (time travel).

**Journal**:

- **Ads**: row counts API = bronze = silver = gold (Meta 4,025, TikTok 3,066, Google 2,611), no duplicate keys. Total 7-day spend from the API is 310,262.72 USD, exactly equal to gold; impressions match too (61,765,797). Meta has 2 rows fewer than yesterday because the API returned fewer rows, not because data was lost (the row count still equals the API).
- **Spend on 24/12 (Christmas Eve) went up compared with 23/12**: Meta +5.1%, TikTok +8.7%, Google +6.0%. Compared with Thursday last week (17/12) the difference is only +0.6% to +1.7%, so this is the usual rise towards the weekend, not an anomaly.
- **Firebase**: bronze matches the source on all 7 days. Silver dropped 107 GA4 events that were sent twice (81 on 20/12, 8 on 22/12, 18 on 23/12). 25 gold tables match silver.
- **Attribution window**: installs for report date 23/12 went up day by day and then stopped: Meta 4,374 (24/12) → 4,714 (25/12) → 4,871 (26/12) → unchanged from 27/12. TikTok and Google also stopped from 26/12. Spend, impressions and clicks did not change. This matches the 3-day attribution window. The DAG reloads 7 days each run, so it always has the latest numbers.
- **BigQuery cost**: 3.85 GB on 25/12 (Firebase 3.46, ads 0.32, ops 0.07). Grafana 0.15 GB.
- **Grafana**: no alerts. VM1 CPU had one point at 94% at 15:05 (1 sample of 5 minutes, from the Airflow dag-processor and worker), RAM peaked at 41%, disk 30.0%.
- **Lesson learned**: comparing with the same weekday of last week shows that the holiday did not skew the numbers, and avoids false alarms.

**Incident**: none

---

## Day 6: 26/12/2026 (Saturday)

**DAG status**

| DAG | Status | Run time | Notes |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:00 → 07:21:43 | Ran on schedule, 12/12 tasks succeeded on the first try. Report date 19/12 → 25/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:15 | Ran on schedule, 6/6 tasks succeeded on the first try. Days 20/12 → 26/12 |
| ops_monitoring | ✅ success | 08:30:00 → 08:30:13 | Ran on schedule, 3/3 tasks succeeded on the first try. Gold has the latest day of all 4 sources |

No manual trigger, no retry.

**Ads Manager reconciliation** (report date: 25/12, Data as reported on: 26/12)

| Platform | Metrics | Ads Manager | gold.fact_ad | Difference |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 19,683.38 / 3,153,395 / 21,306 / 4,874 / 190 | 19,683.38 / 3,153,395 / 21,306 / 4,874 / 190 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 12,173.55 / 2,990,072 / 15,816 / 2,759 / 107 | 12,173.55 / 2,990,072 / 15,816 / 2,759 / 107 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 12,572.24 / 2,761,978 / 23,451 / 3,357 / 136 | 12,572.24 / 2,761,978 / 23,451 / 3,357 / 136 | 0 / 0 / 0 / 0 / 0 |

The gold numbers above are as of 09:00 on 26/12 (time travel).

**Journal**:

- **Ads**: row counts API = bronze = silver = gold (Meta 4,025, TikTok 3,066, Google 2,611), no duplicate keys. Total 7-day spend from the API is 310,117.26 USD, exactly equal to gold; impressions match too (61,835,240).
- **Spend on 25/12 compared with 24/12**: Meta +2.3%, TikTok -0.9%, Google +0.5%. Compared with Friday last week (18/12) the difference is -3.6% to +3.1%.
- **Firebase**: bronze matches the source on all 7 days. Silver dropped 107 GA4 events that were sent twice (81 on 20/12, 8 on 22/12, 18 on 23/12). 25 gold tables match silver. 26/12 has 56,935 events, more than ordinary days (about 36–48 thousand), similar to Saturday last week (19/12: 57,533): players play more at the weekend.
- **BigQuery cost**: 3.85 GB on 26/12 (Firebase 3.46, ads 0.32, ops 0.07). Grafana 0.15 GB.
- **Grafana**: no alerts. VM1 CPU peaked at 46%, RAM 39%, disk 30.1%.
- **Lesson learned**: the Firebase row count of a day does not change between runs (for example 24/12 is always 36,892 events in all 5 runs from 24/12 to 28/12), so reloading 7 days each time does not change old numbers; it is only there to catch late data.

**Incident**: none

---

## Day 7: 27/12/2026 (Sunday)

**DAG status**

| DAG | Status | Run time | Notes |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:00 → 07:21:46 | Ran on schedule, 12/12 tasks succeeded on the first try. Report date 20/12 → 26/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:26 | Ran on schedule, 6/6 tasks succeeded on the first try. Days 21/12 → 27/12 |
| ops_monitoring | ✅ success | 08:30:00 → 08:30:14 | Ran on schedule, 3/3 tasks succeeded on the first try. Gold has the latest day of all 4 sources |

No manual trigger, no retry.

**Ads Manager reconciliation** (report date: 26/12, Data as reported on: 27/12)

| Platform | Metrics | Ads Manager | gold.fact_ad | Difference |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 21,051.71 / 3,339,728 / 22,433 / 5,097 / 207 | 21,051.71 / 3,339,728 / 22,433 / 5,097 / 207 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 13,189.67 / 3,243,238 / 17,438 / 3,093 / 123 | 13,189.67 / 3,243,238 / 17,438 / 3,093 / 123 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 13,435.48 / 2,979,946 / 24,878 / 3,658 / 137 | 13,435.48 / 2,979,946 / 24,878 / 3,658 / 137 | 0 / 0 / 0 / 0 / 0 |

The gold numbers above are as of 09:00 on 27/12 (time travel).

**Journal**:

- **Ads**: row counts API = bronze = silver = gold (Meta 4,025, TikTok 3,066, Google 2,611), no duplicate keys. Total 7-day spend from the API is 309,968.82 USD, exactly equal to gold; impressions match too (61,809,775).
- **Spend on 26/12 (Saturday) went up compared with 25/12**: Meta +7.0%, TikTok +8.3%, Google +6.9%. Compared with Saturday last week (19/12) the difference is -2.3% to +0.5%: the weekend is always higher.
- **Firebase**: bronze matches the source on all 7 days. Silver dropped 101 GA4 events that were sent twice (8 on 22/12, 18 on 23/12, 75 on 27/12). 20/12 (81 duplicate events) is now outside the 7-day window. 25 gold tables match silver.
- **BigQuery cost**: 3.82 GB on 27/12 (Firebase 3.43, ads 0.32, ops 0.07). Grafana 0.15 GB.
- **Grafana**: no alerts. VM1 CPU peaked at 50%, RAM 40%, disk 30.2%. Disk grows slowly, about 0.3% per day (29.0% on 23/12 → 30.2% on 27/12, 28 GB disk). It is not yet clear where most of it comes from: Airflow task logs only added 10 MB, the dag-processor container log 81 MB. 20 GB is still free, so this is not a concern yet; it will be looked at in detail when adding log retention.
- **Lesson learned**: after 7 days, the pipeline runs steadily without any hands-on work. Since 22/12 there has been no retry and no manual trigger.

**Incident**: none

---

## Day 8: 28/12/2026 (Monday, extra day after the 7 days)

**DAG status**

| DAG | Status | Run time | Notes |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:00 → 07:21:41 | Ran on schedule, 12/12 tasks succeeded on the first try. Report date 21/12 → 27/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:36 | Ran on schedule, 6/6 tasks succeeded on the first try. Days 22/12 → 28/12 |
| ops_monitoring | ✅ success | 08:30:01 → 08:30:20 | Ran on schedule, 3/3 tasks succeeded on the first try. Gold has the latest day of all 4 sources |

No manual trigger, no retry.

**Ads Manager reconciliation** (report date: 27/12, Data as reported on: 28/12)

| Platform | Metrics | Ads Manager | gold.fact_ad | Difference |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 22,018.94 / 3,459,236 / 23,232 / 5,367 / 230 | 22,018.94 / 3,459,236 / 23,232 / 5,367 / 230 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 13,568.31 / 3,346,027 / 18,045 / 3,148 / 123 | 13,568.31 / 3,346,027 / 18,045 / 3,148 / 123 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 14,055.13 / 3,075,088 / 25,596 / 3,757 / 136 | 14,055.13 / 3,075,088 / 25,596 / 3,757 / 136 | 0 / 0 / 0 / 0 / 0 |

The gold numbers above were taken at 08:30 on 28/12, after the 07:20 run.

**Journal**:

- **Ads**: row counts API = bronze = silver = gold (Meta 4,025, TikTok 3,066, Google 2,611), no duplicate keys. Total 7-day spend from the API is 309,329.59 USD, exactly equal to gold; impressions match too (61,691,028).
- **Spend on 27/12 (Sunday) compared with 26/12**: Meta +4.6%, TikTok +2.9%, Google +4.6%. Compared with Sunday last week (20/12) the difference is -1.9% to -0.7%.
- **Firebase**: bronze matches the source on all 7 days. Silver dropped 101 GA4 events that were sent twice (8 on 22/12, 18 on 23/12, 75 on 27/12). 25 gold tables match silver.
- **BigQuery cost**: 27/12 used 3.82 GB in total (reported by ops at 08:30). 28/12 up to 08:30 is 3.71 GB.
- **Grafana**: no alerts. VM1 CPU peaked at 65%, RAM 40%, disk 30.2%.

**Incident**: none

---

## 7 days × 3 platforms reconciliation summary

| Report date | Meta | TikTok | Google |
|---|---|---|---|
| 20/12 | ✅ | ✅ | ✅ |
| 21/12 | ✅ | ✅ | ✅ |
| 22/12 | ✅ | ✅ | ✅ |
| 23/12 | ✅ | ✅ | ✅ |
| 24/12 | ✅ | ✅ | ✅ |
| 25/12 | ✅ | ✅ | ✅ |
| 26/12 | ✅ | ✅ | ✅ |
| 27/12 (extra day) | ✅ | ✅ | ✅ |

The Ads Manager numbers for 20/12 and 23/12 → 27/12 were taken on 28/12: for each report date, set "Data as reported on" = the next day (the day the DAG fetched the numbers; for 27/12 choose Today = 28/12), take the "Copy totals" block of each account (10 accounts per platform) and add them up. Spend, impressions, clicks, installs and purchases are exactly equal to gold for all 8 report dates × 3 platforms.

## Operations summary 21/12 → 27/12

- **DAGs**: ads 8 runs (7 scheduled runs at 07:20 and 1 run at 06:00 on the old schedule on 21/12), Firebase 7 runs, ops_monitoring 7 runs. All succeeded. Only 1 retry (21/12, INC-01), no manual trigger.
- **Data contract 08:30**: `ops.gold_sla` records 28/28 (7 days × 4 sources) on time. In reality gold ads was about 20 minutes late on 21/12 (INC-01); ops_monitoring ran late that day, at 10:45, so it did not catch it.
- **Correct numbers**: every day the API's 7-day total spend and impressions exactly equal gold, row counts API = bronze = silver = gold, no duplicate keys. Firebase: bronze matches the source every day, 25 gold tables match silver.
- **BigQuery cost**: 27.95 GB for 7 days (about 4 GB/day), i.e. about 0.17 USD at on-demand prices, still within the free 1 TiB per month.
- **Monitoring** (since 23/12): no alerts on Discord. VM1 RAM normally at about 35–40%, disk 29–30%.

---

## Incident report (template, one section per incident)

### INC-XX: <short name> (dd/mm/yyyy)

| Item | Details |
|---|---|
| Detected at | time, and where (Discord / Airflow / reconciliation) |
| Symptom | which task is red, error message |
| Impact | which tables / days are missing or wrong, was gold ready by 08:30 |
| Root cause | |
| Fix | what was done (clear task, backfill, code fix, PR number ...) |
| Manual trigger? | yes / no, why |
| Prevention | what was changed so it does not happen again |

### INC-01: Gold ads missed the 08:30 deadline because of a deploy (21/12/2026)

| Item | Details |
|---|---|
| Detected at | 23/12, while going through the run history to write the journal. ops_monitoring did not alert, because at 08:30 on 21/12 this DAG had not run yet |
| Symptom | The 07:20 ads run only started at 08:38:26. Task `resolve_run_date` try 1 failed at 08:43:36: "Task did not emit heartbeat within time limit (300 seconds)". Try 2 ran at 08:48:38 and succeeded |
| Impact | `gold.fact_campaign`, `fact_adset`, `fact_ad` were missing 20/12 at 08:30 and complete at about 08:50 (about 20 minutes late). Firebase was not affected, no number was wrong |
| Root cause | (1) The code that moved the ads schedule from 06:00 to 07:20 was merged at 08:37, after 07:20. The 06:00 run on the old schedule ran when the API did not have 20/12 yet. (2) That same deploy recreated the Airflow containers while the first task was running, so the task was cut off and had to wait for a retry |
| Fix | Nothing to do: Airflow created the 07:20 run by itself when it got the new schedule, then retried by itself |
| Manual trigger? | No |
| Prevention | When changing a DAG schedule, deploy the evening before, before the new run time. Before deploying, check that no task is running. A new DAG must be unpaused right after the deploy |
