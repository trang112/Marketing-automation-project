# Big Project 2: Ads & player behaviour data platform (King Studio)

## 1. Purpose

This repo builds a daily data pipeline with **Airflow 3**. It brings 2 data sources into **our own BigQuery project** (`potent-cedar-502509-i1`), organised in 3 Medallion layers: bronze → silver → gold.

| Source | What | From |
|---|---|---|
| **Ads** | Spend and results per ad × day × country | Mock Meta, TikTok and Google Ads APIs (`*.huydata.com`) |
| **Firebase / GA4** | Candy Crush Saga in-game events (installs, sessions, levels, purchases, ad views, ...) | The instructor's `sound-machine-513207-u6.candycrushsaga.events_intraday_YYYYMMDD`, **read only** |

The gold tables answer marketing questions: daily ad spend, performance of each campaign, adset and ad, player revenue and behaviour. They are also the source of the business dashboard.


## 2. Architecture

```
  ADS  (07:20 Vietnam time)                     FIREBASE / GA4  (07:30 Vietnam time)
 ┌──────────────────────────────────┐          ┌──────────────────────────────────┐
 │ Meta / TikTok / Google Ads API   │          │ GA4 events_intraday_YYYYMMDD     │
 │ (mock APIs, *.huydata.com)       │          │ (instructor project, read only)  │
 └─────────────────┬────────────────┘          └─────────────────┬────────────────┘
                   │ extract (Python)                            │ CREATE TABLE ... AS SELECT
 ┌─────────────────▼────────────────┐          ┌─────────────────▼────────────────┐
 │ BRONZE                           │          │ BRONZE                           │
 │ bronze.ads_<platform>_YYYYMMDD   │          │ bronze.events_intraday_YYYYMMDD  │
 └─────────────────┬────────────────┘          └─────────────────┬────────────────┘
                   │ silver_ads_stag_unified.sql                 │ silver_firebase_flat_event.sql
 ┌─────────────────▼────────────────┐          ┌─────────────────▼────────────────┐
 │ SILVER                           │          │ SILVER                           │
 │ silver.ads_stag_unified          │          │ silver.flat_event_YYYYMMDD       │
 └─────────────────┬────────────────┘          └─────────────────┬────────────────┘
                   │ gold_ads_by_level.sql                       │ candycrushsaga_event_table.json
 ┌─────────────────▼────────────────┐          ┌─────────────────▼────────────────┐
 │ GOLD                             │          │ GOLD  (25 events)                │
 │ gold.fact_campaign               │          │ gold.event_<name> (partitioned)  │
 │ gold.fact_adset                  │          │                                  │
 │ gold.fact_ad                     │          │                                  │
 └─────────────────┬────────────────┘          └─────────────────┬────────────────┘
                   │ notify_done / alert_failure                 │ notify_done / alert_failure
                   └──────────────────────┬──────────────────────┘
                          ┌───────────────▼──────────────┐
                          │ DISCORD                      │
                          │ OK:   row counts per layer   │
                          │ FAIL: <dag> / <task> + error │
                          └───────────────▲──────────────┘
                                          │ notify_done / alert_failure
                          ┌───────────────┴──────────────┐
                          │ OPS_MONITORING (08:30)       │
                          │ ops.cost_monitoring: GB/DAG  │
                          │ ops.gold_sla: gold has the   │
                          │ latest source day by 08:30   │
                          └──────────────────────────────┘
```

| Layer | Ads | Firebase |
|---|---|---|
| **bronze**: raw data | `ads_meta_*`, `ads_tiktok_*`, `ads_google_*`: one table per day, schema [ads_bronze.json](dags/schemas/ads_bronze.json) | `events_intraday_*`: an as-is copy of GA4 (nested), plus `extracted_at` |
| **silver**: clean, flat | `ads_stag_unified`: the 3 platforms in one table, assignment column names (`spend_usd`, `installs`, ...), partitioned by `report_date`. Each run MERGEs only its days | `flat_event_*`: 1 row = 1 event (events GA4 sent twice removed), every parameter as a column `<event>_<key>` |
| **ops**: monitoring | `cost_monitoring`: BigQuery GB billed and cost per day × DAG × task. `gold_sla`: the data contract check of each day | (same tables) |
| **gold**: ready for analysis | `fact_campaign`, `fact_adset`, `fact_ad`: 1 row = 1 entity × 1 day × 1 country (`fact_ad` has the same grain as silver); segments from the naming convention: `geo_region`, `campaign_objective` (all 3), `audience_type` (adset, ad), `creative_type` (ad). Partitioned by `report_date`; each run replaces only its days | `event_<name>`: one table per event (25), only that event's columns, short column names, partitioned by `table_date` (the source table's day) |

**Two VMs** (Google Cloud, `asia-southeast1-c`): the pipeline runs on VM1; a second VM watches it from outside (section 7).

```
 VM1 marketing-automation-etl (e2-standard-2)         VM2 monitoring-grafana (e2-small)
┌──────────────────────────────────────────┐        ┌──────────────────────────────────────┐
│ Airflow (7 containers) ──► BigQuery      │        │ Prometheus (reads every 15 s)         │
│ node-exporter :9100  (whole VM)          │◄───────│ Grafana: 2 dashboards + 5 alerts ─────┼──► Discord #monitoring
│ cAdvisor      :8088  (each container)    │internal│   └─ reads ops.* in BigQuery          │
└──────────────────────────────────────────┘   IP   └──────────────────────────────────────┘
```

## 3. Folder structure

```
big_project_2/
├── dags/                                  # Airflow reads this folder
│   ├── ads_combined_ingest_transform.py   # Ads DAG: API -> bronze -> silver -> gold
│   ├── firebase_ingest_transform.py       # Firebase DAG: GA4 -> bronze -> silver -> gold
│   ├── ops_monitoring.py                  # Ops DAG: BigQuery cost + data contract (gold by 08:30)
│   ├── extract_ads/                       # calls each platform's API, returns a DataFrame
│   │   ├── common.py                      #   URLs, tokens, /health (latest date), date_range
│   │   ├── ads_meta.py                    #   get_meta()
│   │   ├── ads_tiktok.py                  #   get_tiktok()
│   │   └── ads_google.py                  #   get_google_data()
│   ├── load/load.py                       # BigQuery: get_client, run_sql, load_df (DataFrame -> one table per day)
│   ├── common/dates.py                    # date_range, every_day, iso: shared by every DAG
│   ├── notify/discord.py                  # send_discord, alert_failure (❌), report_done (✅)
│   ├── schemas/ads_bronze.json            # bronze ads schema (18 columns)
│   ├── sql/
│   │   ├── bronze.firebase_extract.sql    # copy 1 GA4 day -> bronze
│   │   ├── silver_ads_stag_unified.sql    # bronze ads -> silver + duplicate-key check
│   │   ├── gold_ads_by_level.sql          # silver -> 3 fact tables + totals check
│   │   ├── ops_cost_monitoring.sql        # job history -> ops.cost_monitoring
│   │   ├── silver_firebase_flat_event.sql # bronze GA4 -> flat_event for 1 day
│   │   └── candycrushsaga_event_table.json# gold events and the columns of each table
│   └── .airflowignore                     # helper code folders, no DAG in them
├── .github/workflows/
│   ├── ci.yml                             # PR into main: no secret in git, image builds, DAGs import
│   └── cd.yml                             # merge into main: CI again, then deploy to the VM over SSH
├── monitoring/                            # VM2: Prometheus + Grafana (section 7), details in monitoring/README.md
│   ├── docker-compose.yaml                #   VM2: Prometheus and Grafana, on 127.0.0.1 only
│   ├── exporters/docker-compose.yaml      #   VM1: node-exporter and cAdvisor (own compose project)
│   ├── prometheus/prometheus.yml          #   what Prometheus reads, every 15 s
│   ├── grafana/provisioning/              #   data sources, dashboards (JSON) and alerts, loaded at start-up
│   └── tools/gen_grafana_*.py             #   write the dashboard JSON files (dashboards as code)
├── ci/check_dags.py                       # DAG check used by CI and after each deploy
├── docs/PLAN.md                           # progress per assignment level
├── docs/ops_journal.md                    # 7-day ops journal, Ads Manager reconciliation, incident reports
├── Dockerfile                             # apache/airflow:3.3.2 + requirements.txt
├── docker-compose.yml                     # Airflow CeleryExecutor (postgres, redis, apiserver, scheduler, worker, ...)
├── requirements.txt
├── .env.example                           # environment variable template, no real values
├── credentials/                           # service account key (gitignored)
└── logs/, config/, plugins/               # Airflow folders mounted into the containers
```

## 4. Rules per platform

### 4.1 Rules shared by the 3 ads platforms

- **One row** = 1 ad × 1 day × 1 country. Key: `(report_date, platform, ad_id, country_code)`.
- **The latest date with data** comes from each platform's `/health` (`latest_report_date`), not from today's date.
- **Every ID is a STRING.** `account_id` has no prefix (no `act_`).
- **Money is NUMERIC, in USD, rounded to 2 decimals.** Bronze keeps the API names (`spend`, `install`, `purchase`, `purchase_value`); silver renames them to the assignment's names (`spend_usd`, `installs`, `purchases`, `purchase_value_usd`).
- **Bronze**: one table per day, `ads_<platform>_YYYYMMDD`, written with `WRITE_TRUNCATE`. Fetching a day again replaces that day's table, so late-arriving numbers are picked up automatically.
- **Errors that pass by themselves are retried, the others fail at once.** Every request goes through `send()` ([common.py](dags/extract_ads/common.py)): a timeout, a lost connection or an HTTP 5xx is tried again after 5, 10, 20, 40 and 80 seconds (backoff), then the task fails. A rate limit waits as each platform's docs say (rows below). A wrong token or a wrong parameter fails at once: calling again would get the same error.

### 4.2 Meta: [ads_meta.py](dags/extract_ads/ads_meta.py)

| Item | Rule |
|---|---|
| Auth | `access_token` as a URL parameter |
| Accounts | `GET /me/adaccounts`. `account_id` comes from the `account_id` field (no `act_`) |
| Report | `GET /{act_id}/insights` with `level=ad`, `time_increment=1`, `breakdowns=country`, `limit=500` |
| Paging | Follow `paging.next` until there is none |
| Errors | Every error is **HTTP 400** with `{"error": {"code": ...}}`: read `error.code`, not the status. `17` = rate limited (wait 60 seconds, call again). `190` (token) and `100` (parameter) fail at once |
| Metrics | install = `actions[mobile_app_install]`. purchase and purchase_value = `actions` / `action_values[app_custom_event.fb_mobile_purchase]` |

### 4.3 TikTok: [ads_tiktok.py](dags/extract_ads/ads_tiktok.py)

| Item | Rule |
|---|---|
| Auth | `Access-Token` header |
| Accounts | `GET /oauth2/advertiser/get/` |
| Report | `GET /report/integrated/get/` with `BASIC`, `AUCTION_AD`, dimensions `ad_id, stat_time_day, country_code` |
| Paging | `page` / `page_size=1000`, loop until `page_info.total_page` |
| Errors | The API **always returns HTTP 200**, so check `code` in the body: `0` = success, `40100` = rate limited (wait the seconds given in `message`, at most 60). `40001` (parameter), `40002` (advertiser), `40105` (token) fail at once, with the `request_id` |
| Renames | adgroup → adset, `conversion` → install, `total_purchase_value` → purchase_value |

### 4.4 Google Ads: [ads_google.py](dags/extract_ads/ads_google.py)

| Item | Rule |
|---|---|
| Auth | `Authorization: Bearer`, `developer-token` and `login-customer-id` headers |
| Accounts | `GET /customers:listAccessibleCustomers`; account names via GAQL `FROM customer` |
| Report | GAQL `searchStream` on `ad_group_ad`, filtered with `segments.date BETWEEN ...`. Results arrive in several batches; loop over all of them |
| Country | `segments.geo_target_country` is `geoTargetConstants/<id>`; turn it into a country code with the `geo_target_constant` lookup |
| Money | `cost_micros / 1,000,000` |
| Metrics | install = `conversions`. purchase = `all_conversions − conversions`. purchase_value = `conversions_value` |
| Errors | Read the HTTP status: `429` = rate limited (wait for the `Retry-After` header). `400` (GAQL), `401` (token), `403` (access) fail at once |

### 4.5 Firebase / GA4: [firebase_ingest_transform.py](dags/firebase_ingest_transform.py)

| Item | Rule |
|---|---|
| Source | Instructor's project, **read only**. No table is ever written there |
| Source timing | The new `events_intraday_<day>` table appears at about 00:15 UTC (07:15 Vietnam time). The source **keeps only about the last 30 days**, so bronze is the only place that keeps older days |
| Bronze | Copy the whole table per day (`CREATE OR REPLACE ... AS SELECT *`), plus `extracted_at` |
| Silver | `flat_event_YYYYMMDD`: 1 row = 1 event, every parameter as a column `<event>_<key>` (filled only on rows of that event). User properties are in the `up_*` columns |
| Duplicates | GA4 has no `event_id` and sometimes sends an event twice, about 800 rows in 39 days. Silver keeps **one row per `user_pseudo_id + event_timestamp + event_name`** (the one with the smallest `event_bundle_sequence_id`), whatever its parameters. The rows dropped are in the task log (per day) and the Discord message (total), and an `ASSERT` checks silver rows + dropped rows = bronze rows |
| Gold | Each event in [candycrushsaga_event_table.json](dags/sql/candycrushsaga_event_table.json) becomes a table `event_<name>`, partitioned by `table_date` (= the day of the bronze / silver table) and clustered by `user_pseudo_id`. Each run replaces its days in one transaction (DELETE + INSERT). **Add an event to the JSON to get its table**, past days included. To change an event's columns, drop its table: the next run rebuilds it |
| IAP revenue | Use `event_value_in_usd`, only present on `in_app_purchase` and `iap_purchase`. `price` is in micros and not in USD |

## 5. DAG schedules

All DAGs use Vietnam time (`Asia/Ho_Chi_Minh`) and share these settings: `catchup=False`, `max_active_runs=1`, `retries=2` (5 minutes apart), `execution_timeout=30 minutes`. A task that fails for good posts ❌ to Discord.

| DAG | Schedule | Tasks | Default date window |
|---|---|---|---|
| `ads_combined_ingest_transform` | **07:20 every day** (`20 7 * * *`), after yesterday's numbers land at about 07:10 (00:10 UTC) | `resolve_run_date → extract_<platform> → load_<platform>` (the 3 platforms in parallel) `→ check_rows → check_api → silver_ads → gold_ads → notify_done` | 7 days back from **each** platform's `latest_report_date` |
| `firebase_ingest_transform` | **07:30 every day** (`30 7 * * *`), after the source's new table lands at about 07:15 | `resolve_run_date → extract_events → check_rows → silver_flat_event → gold_event_tables → notify_done` | The 7 latest source days, plus any source day not yet in bronze |
| `ops_monitoring` | **08:30 every day** (`30 8 * * *`): the data contract's deadline | `cost_monitoring` and `gold_sla` side by side `→ notify_done` | Cost: the last 7 days. Contract: today |

**Why each run fetches 7 days again:** the numbers of the most recent days still change (late-arriving data: installs come in late). Fetching the whole window again keeps those days up to date. It also makes up for a failed run, as long as the failure lasts less than 7 days.

**Silver and gold fill in missing days (Firebase):**
- Silver processes the days just loaded into bronze, plus any bronze day not yet in silver.
- Gold processes the days silver just built. An event with no gold table yet gets every silver day.

**Each run only touches its own days, in every layer:**
- Ads silver reads only this run's bronze tables (`_TABLE_SUFFIX BETWEEN ...`) and MERGEs them into `ads_stag_unified` (same key: update, new key: insert, key gone from bronze: delete). Ads gold recomputes these days from silver and replaces them in the 3 fact tables in one transaction.
- Firebase works one day table at a time; gold replaces its days in `event_<name>` in one transaction per event.
- Why: BigQuery limits the tables one query may read and the partitions one job may change (4,000), and a full rebuild costs more every day. Reading and writing ~7 days per run stays the same size however long the history grows. A table holds up to 10,000 daily partitions (~27 years).
- Storage: bronze keeps one table per day (like the GA4 source); silver and gold are partitioned tables (ads: 4 tables, Firebase gold: 25 tables instead of 25 × days).

**Manual re-run (backfill):** in the Airflow UI choose **Trigger DAG** and fill in `run_date_from` and `run_date_to` (`YYYY-MM-DD`, both or neither). The DAG runs exactly those days through all 3 layers.

## 6. Data checks and alerts

| Step | Check | When it fails |
|---|---|---|
| Ads `load_<platform>` | The API returned 0 rows, or the columns differ from `ads_bronze.json` | Task fails |
| Ads `check_rows` | Rows returned by the API = rows in BigQuery, **per day** | Task fails |
| Ads `check_api` | `check_rows` only proves DataFrame = bronze. This asks each API again **at account level** (Meta `level=account`, TikTok `AUCTION_ADVERTISER`, Google `FROM customer`) and compares spend and impressions **per account per day** with bronze's sums (spend may differ by up to 0.005 USD per row, from rounding). TikTok and Google also give the row count of the ad-level request (`page_info.total_number`, `totalResultsCount`), compared with bronze's rows. Catches pages or ads the extract missed | Task fails |
| `silver_ads` | `ASSERT` no duplicated key `(report_date, platform, ad_id, country_code)` in this run's bronze; after the MERGE, silver's rows for these days = bronze's | Task fails |
| `gold_ads` | `ASSERT` total `spend_usd` and `impressions` of each fact table = silver's, for this run's days, **before** anything is written; names follow the naming convention | Task fails |
| Firebase `check_rows` | Bronze rows = source rows, per day (table metadata, no query cost) | Task fails |
| `silver_flat_event` | `ASSERT` silver rows + duplicated rows in bronze (same user + timestamp + event) = bronze rows, per day | Task fails |
| `gold_event_tables` | Rows of each event table = that event's rows in silver, per day | Task fails |
| `ops_monitoring` / `gold_sla` | **Data contract**: at 08:30 gold holds the latest day of every source (ads: each platform's `/health`; Firebase: newest GA4 table), written to `ops.gold_sla` | Task fails at once (no retry) |
| `ops_monitoring` / `cost_monitoring` | Yesterday's BigQuery GB billed over 30 GB | ⚠️ line in the ✅ message |

- **Failure:** once retries are spent, `alert_failure` posts `❌ <dag> / <task> failed` with the error to Discord.
- **Success:** `notify_done` posts ✅ with bronze rows per platform, API account totals = bronze (ads), silver rows (and duplicated keys = 0), and the gold-vs-silver comparison.

## 7. Monitoring (Prometheus + Grafana)

The checks in section 6 run inside Airflow: if Airflow or its VM is down, nobody posts anything. So a second VM watches VM1 from outside. Details and commands: [monitoring/README.md](monitoring/README.md).

| Part | Runs on | What it does |
|---|---|---|
| node-exporter | VM1, internal IP, port 9100 | Numbers of the whole VM: CPU, RAM, disk, load, uptime |
| cAdvisor | VM1, internal IP, port 8088 | RAM and CPU of each Docker container |
| Prometheus | VM2, `127.0.0.1:9090` | Reads both exporters every 15 seconds over the internal IP, keeps 15 days |
| Grafana | VM2, `127.0.0.1:3000` | 2 dashboards and 5 alerts; reads Prometheus and BigQuery (`ops.*`) |

On VM1 the exporters are a separate compose project (`monitoring/exporters/`): CD (`docker compose up --remove-orphans` in the repo root) never touches them, and starting or stopping them never restarts Airflow.

**Dashboards** (folder *Data Platform*, built from JSON in the repo, not by clicking):

| Dashboard | Source | Shows |
|---|---|---|
| VM & Containers | Prometheus | CPU, RAM, disk, load and uptime of VM1, exporters UP/DOWN, RAM and CPU per container (`scheduler`, `worker`, `postgres`, ...) |
| Pipeline & BigQuery cost | BigQuery `ops.gold_sla`, `ops.cost_monitoring` | Sources on time today (x/4), data contract per day × source, last ops check, GB billed yesterday and over 30 days, cost, GB per day and DAG, top tasks by GB |

**Alerts**, sent to a separate Discord channel (not the DAG channel), repeated every 4 hours while they fire:

| Alert | Fires when | Checked |
|---|---|---|
| VM1 unreachable | node-exporter or cAdvisor does not answer for 5 min | every minute |
| VM1 disk above 80% | for 10 min | every minute |
| VM1 RAM above 90% | for 10 min | every minute |
| Airflow container stopped | fewer than 7 running Airflow containers for 5 min (counted by name, `airflow-init` left out) | every minute |
| Gold not on time today | after 09:00 VN, fewer than 4 sources on time in `ops.gold_sla` today: Airflow did not run `ops_monitoring` | every hour (one small BigQuery query) |

Gold lateness and BigQuery cost are already reported by `ops_monitoring` in the DAG channel; the last alert covers what the DAG cannot report: Airflow not running at all.

**Open Grafana** (no port is open to the internet), then http://localhost:3000:
```bash
ssh -i ~/.ssh/<key> -N -L 3000:localhost:3000 -L 9090:localhost:9090 <vm2_user>@<vm2_ip>
```

**Update VM2:** CD deploys VM1 only. After a merge that changes `monitoring/`:
```bash
cd ~/Marketing-automation-project && git pull && cd monitoring && docker compose up -d && docker compose restart grafana
```

## 8. Runbook

What to do when Discord shows ❌ or ⚠️ (DAG channel) or 🔴 (Grafana, monitoring channel), or a task is red in Airflow. Every write is idempotent (`WRITE_TRUNCATE`, `MERGE`, `DELETE + INSERT` in a transaction), so running a task again never adds rows twice. A new kind of problem: add a row here and write an incident report in [docs/ops_journal.md](docs/ops_journal.md).

| Signal | Usual cause | What to do |
|---|---|---|
| ❌ `load_<platform>`: `No rows to load` | The platform's nightly job is late: `latest_report_date` on `/health` has not moved | Open `<api>/health`. When the date moves, Clear `extract_<platform>` (with downstream) |
| ❌ `load_<platform>`: `columns differ from ads_bronze.json` | The extract's columns changed (a field renamed or added) | Fix the mapping in `extract_ads/ads_<platform>.py` or the schema file, in a PR |
| ❌ `check_rows` | Bronze rows of a day differ from what the API returned (a load cut off half-way) | Clear `extract_<platform>` with downstream |
| ❌ `check_api` | Bronze spend / impressions / rows of an account and day differ from the API's account totals: the extract missed a page or an account | The log lists account, day and both numbers. Clear `extract_<platform>` with downstream; if it comes back, compare that day on Ads Manager |
| ❌ any ads task: Meta `190`, TikTok `40105`, Google `401` | Wrong or expired token | Fix the token in `.env` on the VM (never in git). The next task run reads `.env` again, no restart needed. Clear the task |
| Log shows `too many requests, waiting ...` many times | Rate limit (60 requests per minute): a long backfill, or another script using the same token | Nothing if the task ends. If it hits the 30-minute timeout, backfill a shorter date range |
| ❌ `still failing after 5 retries` | The API is down (timeouts or HTTP 5xx for about 2.5 minutes) | Check `/health`. Clear the task later; if the API stays down, the next day's run fetches these days again (7-day window) |
| ❌ Firebase `resolve_run_date` / `check_rows` | The GA4 source table of the day is late (it lands at about 07:15) or still being written | Wait until `events_intraday_<day>` exists in the source, then Clear `resolve_run_date` with downstream |
| ❌ `silver_ads`: duplicated keys | The API returned the same ad + day + country twice | Look at that day's bronze table; Clear `extract_<platform>` with downstream; report it if it stays |
| ❌ `silver_flat_event`: `ASSERT` | Silver rows + duplicates ≠ bronze rows for a day | Clear `extract_events` with downstream (copies the day again) |
| ❌ `gold_ads` / `gold_event_tables`: totals or rows differ | The script stopped before `COMMIT`: nothing was written | Clear the task; if it comes back, check silver for those days |
| ❌ `ops_monitoring` / `gold_sla` | Data contract missed: gold has no data for the source's latest day at 08:30 (an ingest DAG failed or ran late) | Fix the ingest DAG first. Write an incident report. Then Clear `gold_sla` to record that gold is back |
| ⚠️ BigQuery over 30 GB in a day | A long backfill, or a query that reads all partitions | `SELECT * FROM ops.cost_monitoring ORDER BY gb_billed DESC` shows the DAG and task |
| CD red: `git pull --ff-only` failed | Files changed by hand on the VM, or main's history was rewritten | SSH to the VM, `git status`. If the local changes are not needed: `git fetch && git reset --hard origin/main`, then run the CD again |
| CD red: `check_dags.py` | A DAG file fails to import on the VM | The CD log shows the error. Fix it in a new PR |
| Tasks fail with `No space left on device` | Old Docker images or task logs fill the 30 GB disk | `docker image prune -f`; delete old folders in `logs/` |
| No Discord message at all | `DISCORD_WEBHOOKS` missing or wrong in `.env` | The task log shows `Discord send failed` or `no DISCORD_WEBHOOKS`. Fix `.env` |
| 🔴 Grafana *VM1 unreachable* | VM1 stopped or rebooting, or an exporter container stopped | GCP Console: is VM1 running? Start it. If VM1 is up: `cd ~/Marketing-automation-project/monitoring/exporters && docker compose up -d` |
| 🔴 Grafana *VM1 disk above 80%* | Airflow task logs or old Docker images | Same as `No space left on device` above, before it happens |
| 🔴 Grafana *VM1 RAM above 90%* | A heavy task, or a container that keeps growing | Dashboard *VM & Containers* → *RAM per container* shows which one. Restart that container outside 07:20–08:30 |
| 🔴 Grafana *Airflow container stopped* | A container crashed, or a deploy is stuck | `docker compose ps` on VM1, `docker compose logs <service>`, then `docker compose up -d` |
| 🔴 Grafana *Gold not on time today* | Airflow did not run: VM1 down, scheduler stopped, or the DAGs are paused | Check the alerts above first. Then the Airflow UI: unpause, Clear the failed tasks. Write an incident report |

**Run a task again:** Airflow UI → the DAG run → the task → **Clear**, with *Downstream* ticked.
**Backfill a date range:** **Trigger DAG** with `run_date_from` / `run_date_to` (see section 5).
Write every manual trigger and its reason in the ops journal: the 7 days must be scheduled runs.

## 9. Setup and run

**Requirements:** Docker and Docker Compose; a service account with BigQuery access to our project and read access to the instructor's GA4 dataset; tokens for the 3 Ads APIs; a Discord webhook.

```bash
# 1. Environment variables: copy the template, then fill in every empty value.
#    GCP_PROJECT_ID is the project every table is written to: the SQL files hold {project},
#    and the DAGs fill it in from this value.
cp .env.example .env

# 2. Service account key (gitignored)
mkdir -p credentials && cp /path/to/key.json credentials/bq-sa.json

# 3. Build the image and start Airflow
docker compose up -d --build

# 4. Open the UI at http://localhost:${AIRFLOW_PORT}, log in with AIRFLOW_ADMIN_USERNAME / AIRFLOW_ADMIN_PASSWORD,
#    then unpause the 3 DAGs (new DAGs start paused: DAGS_ARE_PAUSED_AT_CREATION=true).
#    From the command line: docker compose exec airflow-scheduler airflow dags unpause <dag_id>
```

Useful commands:
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors              # DAG files that fail to load
docker compose exec airflow-scheduler airflow dags test firebase_ingest_transform  # one full run, no scheduler
cd dags && python3 -m extract_ads.ads_meta                                         # test one platform's extract
cd dags && python3 -m notify.discord                                               # send a test Discord message
```

## 10. CI/CD (GitHub Actions)

```
feature branch ── PR into main ──> CI ──(review, Rebase and merge)──> main ──> CD: CI again ──> deploy to VM
```

**CI** ([ci.yml](.github/workflows/ci.yml)) runs on every PR into `main` and needs no secret:

| Job | Fails when |
|---|---|
| `no-secrets` | `.env`, `credentials/`, `keys/`, `*.pem` or an API sample JSON is tracked, or the code holds a Discord webhook URL, a service account key or a hard-coded token |
| `dags` | The image does not build from `Dockerfile` + `requirements.txt`, a DAG file fails to import, a DAG is missing or unexpected, its schedule changed, `catchup` is on, or it has no Discord failure alert ([check_dags.py](ci/check_dags.py)) |

**CD** ([cd.yml](.github/workflows/cd.yml)) runs on every push to `main` (or the *Run workflow* button). It runs CI first, then SSHes into the VM:

```bash
cd ~/Marketing-automation-project
git checkout main && git pull --ff-only origin main
docker compose up -d --build --remove-orphans    # recreates only containers whose image or config changed
docker image prune -f                            # old images would fill the 30 GB disk
docker compose ps
docker compose exec -T airflow-scheduler python /opt/big_project_2/ci/check_dags.py
```

`dags/` is mounted into the containers, so a change to DAG code only needs `git pull`: no container restarts and running tasks keep going. A change to `Dockerfile`, `requirements.txt` or `docker-compose.yml` recreates the Airflow containers and stops running tasks, so merge those outside 07:20–08:30 (Vietnam time), when the DAGs run.

**Repository secrets** (Settings > Secrets and variables > Actions): `VM_HOST` (the VM's static IP), `VM_USER` (the VM's Linux user), `VM_SSH_KEY` (private key of a key pair used only for deploys; its public key is in the VM's `~/.ssh/authorized_keys`). `.env` and `credentials/` are never sent by CI/CD: they stay on the VM.

## 11. Security

**Secrets**
- **Never commit** `.env`, `credentials/`, keys or tokens. They are in `.gitignore`, together with the API sample JSON files (`meta_insights.json` holds a real token in `paging.next`). The CI job `no-secrets` fails a PR that tracks one of these files or holds a webhook URL, a service account key or a token (section 10).
- On the VM, `.env` and the service account key are readable by their owner only (`chmod 600`). `.dockerignore` keeps them out of the Docker image: the containers read them from the mounted folder (the key read-only).
- The code **never prints a token's value**, only its length, e.g. `META_ACCESS_TOKEN: OK (with 48 characters)`. Meta's `paging.next` URL holds the token, so `send()` prints URLs without their query string.
- The Discord webhook is a secret too; it lives only in `.env`. The monitoring channel's webhook and the Grafana admin password live only in `monitoring/.env` on VM2 (`chmod 600`).
- CI/CD never sees `.env` or the key. GitHub only holds the deploy secrets `VM_HOST`, `VM_USER`, `VM_SSH_KEY` (section 10).

**Access to the VM and the Airflow UI**
- SSH accepts keys only (password login is off).
- The Airflow UI is not open to the internet: the firewall allows its port only from the owner's own IP addresses. From anywhere else, use an SSH tunnel, then open http://localhost:8082:
  ```bash
  ssh -i ~/.ssh/<key> -N -L 8082:localhost:${AIRFLOW_PORT} <vm_user>@<vm_ip>
  ```
- Only the TCP ports in use reach the VM: SSH and the UI port (limited as above). Unused default rules such as RDP (3389) are deleted.
- **VM2 (monitoring)**: only SSH (keys only, password login off) listens on a public port. Grafana (3000) and Prometheus (9090) listen on `127.0.0.1`, opened through an SSH tunnel (section 7). The exporters on VM1 listen on VM1's internal IP only, and no firewall rule opens 9100 or 8088 to the internet.

**Least privilege**
- The pipeline's service account has 3 BigQuery roles on our project and nothing else: *BigQuery Data Editor* (write tables), *BigQuery Job User* (run queries), *BigQuery Resource Viewer* (read its own job history for `ops_monitoring`).
- Grafana on VM2 uses **no key file**: VM2 runs with its own service account `grafana-reader` attached (*BigQuery Data Viewer* + *BigQuery Job User*: read and query, never write), and Grafana gets a token that lives 1 hour from the VM's metadata server (`authenticationType: gce`).
- **No table is ever written to the instructor's project.** The source project is read only: its name appears only as the `FROM` of the bronze copy (`{source}` in [bronze.firebase_extract.sql](dags/sql/bronze.firebase_extract.sql)); every write goes to `{project}` = `GCP_PROJECT_ID`.

## 12. BigQuery cost

Every query carries the labels `dag` and `task`. Each morning `ops_monitoring` reads the service account's job history (`INFORMATION_SCHEMA.JOBS_BY_USER`, needs the role *BigQuery Resource Viewer*) and writes GB billed and cost (6.25 USD per TiB) per day × DAG × task to `ops.cost_monitoring`. Discord shows yesterday's total, with ⚠️ above 30 GB in a day (the 1 TB free tier spread over 31 days). Estimate per run:

| DAG | Billed per run | Note |
|---|---|---|
| Ads | about 0.2 GB (5 jobs) | The data is small. Most of the cost comes from the 10 MB minimum billed per statement |
| Firebase | about 3.7 GB (196 jobs) | Bronze and silver about 60 MB per day × 7 days, plus gold 25 events × 7 days × the 10 MB minimum |
| Ops | under 0.1 GB | Job history and 2 small queries on gold |

Measured in `ops.cost_monitoring` (13/12 → 19/12): about 3.9 GB per day, so about 120 GB per month, inside the 1 TB free tier.

## 13. Known limitations

- **GA4 only has Candy Crush Saga, and only United States users.** Any analysis joining ads with GA4 applies to this game only.
- **GA4 campaign names** (`GA_CandyCrushSaga_...`, `FB_CandyCrushSaga_...`) **do not match** the Ads API campaign names (`BBS_...`). Ads and GA4 are different games with no shared campaign or install, so ROAS D7 per campaign and an Ads vs GA4 revenue comparison would not mean anything: they are not built.
- **Bronze keeps more days than the GA4 source**, which keeps only about 30 days. Do not compare total rows of bronze with the source; compare per day only.
- **The latest ads day can be incomplete**, e.g. Google's latest day had 373 rows while other days had 375. The next day's run fetches that day again.
- **The GA4 source replays one week of data with shifted dates.** About 80% of users come back exactly 7 days later, and `user_first_touch_timestamp` moves by 7 days too, so D7 retention (72%) is far above D1 (4%). Retention and LTV on the dashboard show the method, not real player behaviour.
- **CD deploys VM1 only.** After a merge that changes `monitoring/`, VM2 is updated by hand (`git pull`, section 7).
- **Nothing watches VM2 itself.** If VM2 stops, Grafana alerts stop too. The DAG channel still gets its daily messages from VM1, so a morning with DAG messages but a broken Grafana tunnel means: check VM2 in the GCP Console.
