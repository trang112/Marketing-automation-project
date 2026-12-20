# Big Project 2: Ads & player behaviour data platform (King Studio)

## 1. Purpose

This repo builds a daily data pipeline with **Airflow 3**. It brings 2 data sources into **our own BigQuery project** (`potent-cedar-502509-i1`), organised in 3 Medallion layers: bronze → silver → gold.

| Source | What | From |
|---|---|---|
| **Ads** | Spend and results per ad × day × country | Mock Meta, TikTok and Google Ads APIs (`*.huydata.com`) |
| **Firebase / GA4** | Candy Crush Saga in-game events (installs, sessions, levels, purchases, ad views, ...) | The instructor's `sound-machine-513207-u6.candycrushsaga.events_intraday_YYYYMMDD`, **read only** |

The gold tables answer marketing questions: daily ad spend, performance of each campaign, adset and ad, player revenue and behaviour. They are also the base for the next steps: ROAS D7, Ads vs GA4 revenue comparison, and the dashboard.


## 2. Architecture

```
  ADS  (06:00 Vietnam time)                     FIREBASE / GA4  (07:30 Vietnam time)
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
                          └──────────────────────────────┘
```

| Layer | Ads | Firebase |
|---|---|---|
| **bronze**: raw data | `ads_meta_*`, `ads_tiktok_*`, `ads_google_*`: one table per day, schema [ads_bronze.json](dags/schemas/ads_bronze.json) | `events_intraday_*`: an as-is copy of GA4 (nested), plus `extracted_at` |
| **silver**: clean, flat | `ads_stag_unified`: the 3 platforms in one table, assignment column names (`spend_usd`, `installs`, ...), partitioned by `report_date`. Each run MERGEs only its days | `flat_event_*`: 1 row = 1 event (events GA4 sent twice removed), every parameter as a column `<event>_<key>` |
| **gold**: ready for analysis | `fact_campaign`, `fact_adset`, `fact_ad`: 1 row = 1 entity × 1 day × 1 country (`fact_ad` has the same grain as silver); segments from the naming convention: `geo_region`, `campaign_objective` (all 3), `audience_type` (adset, ad), `creative_type` (ad). Partitioned by `report_date`; each run replaces only its days | `event_<name>`: one table per event (25), only that event's columns, short column names, partitioned by `table_date` (the source table's day) |

## 3. Folder structure

```
big_project_2/
├── dags/                                  # Airflow reads this folder
│   ├── ads_combined_ingest_transform.py   # Ads DAG: API -> bronze -> silver -> gold
│   ├── firebase_ingest_transform.py       # Firebase DAG: GA4 -> bronze -> silver -> gold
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
│   │   ├── silver_firebase_flat_event.sql # bronze GA4 -> flat_event for 1 day
│   │   └── candycrushsaga_event_table.json# gold events and the columns of each table
│   └── .airflowignore                     # helper code folders, no DAG in them
├── .github/workflows/
│   ├── ci.yml                             # PR into main: no secret in git, image builds, DAGs import
│   └── cd.yml                             # merge into main: CI again, then deploy to the VM over SSH
├── ci/check_dags.py                       # DAG check used by CI and after each deploy
├── powerbi/                               # Power BI dashboard (PBIP: open BP2_Dashboard.pbip)
│   ├── BP2_Dashboard.SemanticModel/       #   tables, relationships, DAX measures (model.bim)
│   ├── BP2_Dashboard.Report/              #   4 pages (report.json)
│   └── sql/                               #   the BigQuery SQL each Power BI table runs, on gold only
├── docs/PLAN.md                           # design plan per assignment level
├── Big Project 2 _ Solution.ipynb         # instructor's walkthrough notebook (3 Ads APIs)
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
- **Rate limits**: wait and call again instead of failing the task. Any other error fails at once.

### 4.2 Meta: [ads_meta.py](dags/extract_ads/ads_meta.py)

| Item | Rule |
|---|---|
| Auth | `access_token` as a URL parameter |
| Accounts | `GET /me/adaccounts`. `account_id` comes from the `account_id` field (no `act_`) |
| Report | `GET /{act_id}/insights` with `level=ad`, `time_increment=1`, `breakdowns=country`, `limit=500` |
| Paging | Follow `paging.next` until there is none |
| Rate limit | Error `code 17`: wait 60 seconds, then call again |
| Metrics | install = `actions[mobile_app_install]`. purchase and purchase_value = `actions` / `action_values[app_custom_event.fb_mobile_purchase]` |

### 4.3 TikTok: [ads_tiktok.py](dags/extract_ads/ads_tiktok.py)

| Item | Rule |
|---|---|
| Auth | `Access-Token` header |
| Accounts | `GET /oauth2/advertiser/get/` |
| Report | `GET /report/integrated/get/` with `BASIC`, `AUCTION_AD`, dimensions `ad_id, stat_time_day, country_code` |
| Paging | `page` / `page_size=1000`, loop until `page_info.total_page` |
| Errors | The API **always returns HTTP 200**, so check `code` in the body: `0` = success, `40001` = rate limited (wait 60 seconds) |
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
| Rate limit | HTTP `429`: wait for the `Retry-After` header |

### 4.5 Firebase / GA4: [firebase_ingest_transform.py](dags/firebase_ingest_transform.py)

| Item | Rule |
|---|---|
| Source | Instructor's project, **read only**. No table is ever written there |
| Source timing | The new `events_intraday_<day>` table appears at about 00:15 UTC (07:15 Vietnam time). The source **keeps only about the last 30 days**, so bronze is the only place that keeps older days |
| Bronze | Copy the whole table per day (`CREATE OR REPLACE ... AS SELECT *`), plus `extracted_at` |
| Silver | `flat_event_YYYYMMDD` keeps **every event**, one row per `user_pseudo_id + event_timestamp + event_name`: GA4 sometimes sends an event twice (same params, only their order differs), about 800 rows in 39 days. Column `<event>_<key>` is filled only on rows of that event. User properties are in the `up_*` columns |
| Gold | Each event in [candycrushsaga_event_table.json](dags/sql/candycrushsaga_event_table.json) becomes a table `event_<name>`, partitioned by `table_date` (= the day of the bronze / silver table) and clustered by `user_pseudo_id`. Each run replaces its days in one transaction (DELETE + INSERT). **Add an event to the JSON to get its table**, past days included. To change an event's columns, drop its table: the next run rebuilds it |
| IAP revenue | Use `event_value_in_usd`, only present on `in_app_purchase` and `iap_purchase`. `price` is in micros and not in USD |
| No de-duplication | GA4 has no `event_id`. Rows with the same user, timestamp and event name but different parameters are real events, not copies |

## 5. DAG schedules

Both DAGs use Vietnam time (`Asia/Ho_Chi_Minh`) and share these settings: `catchup=False`, `max_active_runs=1`, `retries=2` (5 minutes apart), `execution_timeout=30 minutes`. A task that fails for good posts ❌ to Discord.

| DAG | Schedule | Tasks | Default date window |
|---|---|---|---|
| `ads_combined_ingest_transform` | **06:00 every day** (`0 6 * * *`) | `resolve_run_date → extract_<platform> → load_<platform>` (the 3 platforms in parallel) `→ check_rows → check_api → silver_ads → gold_ads → notify_done` | 7 days back from **each** platform's `latest_report_date` |
| `firebase_ingest_transform` | **07:30 every day** (`30 7 * * *`), after the source's new table lands at about 07:15 | `resolve_run_date → extract_events → check_rows → silver_flat_event → gold_event_tables → notify_done` | The 7 latest source days, plus any source day not yet in bronze |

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

- **Failure:** once retries are spent, `alert_failure` posts `❌ <dag> / <task> failed` with the error to Discord.
- **Success:** `notify_done` posts ✅ with bronze rows per platform, API account totals = bronze (ads), silver rows (and duplicated keys = 0), and the gold-vs-silver comparison.

## 7. Setup and run

**Requirements:** Docker and Docker Compose; a service account with BigQuery access to our project and read access to the instructor's GA4 dataset; tokens for the 3 Ads APIs; a Discord webhook.

```bash
# 1. Environment variables: copy the template, then fill in every empty value
cp .env.example .env

# 2. Service account key (gitignored)
mkdir -p credentials && cp /path/to/key.json credentials/bq-sa.json

# 3. Build the image and start Airflow
docker compose up -d --build

# 4. Open the UI at http://localhost:${AIRFLOW_PORT}, log in with AIRFLOW_ADMIN_USERNAME / AIRFLOW_ADMIN_PASSWORD,
#    then unpause both DAGs.
```

Useful commands:
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors              # DAG files that fail to load
docker compose exec airflow-scheduler airflow dags test firebase_ingest_transform  # one full run, no scheduler
cd dags && python3 -m extract_ads.ads_meta                                         # test one platform's extract
cd dags && python3 -m notify.discord                                               # send a test Discord message
```

## 8. CI/CD (GitHub Actions)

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

`dags/` is mounted into the containers, so a change to DAG code only needs `git pull`: no container restarts and running tasks keep going. A change to `Dockerfile`, `requirements.txt` or `docker-compose.yml` recreates the Airflow containers and stops running tasks, so merge those outside 06:00–08:30 (Vietnam time).

**Repository secrets** (Settings > Secrets and variables > Actions): `VM_HOST` (the VM's static IP), `VM_USER` (the VM's Linux user), `VM_SSH_KEY` (private key of a key pair used only for deploys; its public key is in the VM's `~/.ssh/authorized_keys`). `.env` and `credentials/` are never sent by CI/CD: they stay on the VM.

## 9. Security

- **Never commit** `.env`, `credentials/`, keys or tokens. They are in `.gitignore`, together with the API sample JSON files (`meta_insights.json` holds a real token in `paging.next`).
- The code **never prints a token's value**, only its length, e.g. `META_ACCESS_TOKEN: OK (with 48 characters)`.
- The Discord webhook is a secret too; it lives only in `.env`.
- **No table is ever written to the instructor's project.** The source project is read only.

## 10. BigQuery cost

Every query carries the labels `dag` and `task`, so cost per DAG can be looked up in `INFORMATION_SCHEMA.JOBS`. Estimate per run:

| DAG | Billed per run | Note |
|---|---|---|
| Ads | about 0.2 GB | The data is small. Most of the cost comes from the 10 MB minimum billed per statement |
| Firebase | about 2–3 GB | Bronze and silver about 60 MB per day × 7 days, plus gold 25 events × 7 days × the 10 MB minimum |

About 100 GB per month in total, inside the 1 TB free tier.

## 11. Known limitations

- **GA4 only has Candy Crush Saga, and only United States users.** Any analysis joining ads with GA4 applies to this game only.
- **GA4 campaign names** (`GA_CandyCrushSaga_...`, `FB_CandyCrushSaga_...`) **do not match** the Ads API campaign names (`BBS_...`). ROAS D7 can therefore be joined by install date only, not by campaign.
- **Bronze keeps more days than the GA4 source**, which keeps only about 30 days. Do not compare total rows of bronze with the source; compare per day only.
- **The latest ads day can be incomplete**, e.g. Google's latest day had 373 rows while other days had 375. The next day's run fetches that day again.
- **The GA4 source replays one week of data with shifted dates.** About 80% of users come back exactly 7 days later, and `user_first_touch_timestamp` moves by 7 days too, so D7 retention (72%) is far above D1 (4%). Retention and LTV on the dashboard show the method, not real player behaviour.

## 12. Power BI dashboard

[powerbi/BP2_Dashboard.pbip](powerbi/BP2_Dashboard.pbip) is a Power BI project (PBIP): text files that git can diff. It reads **gold only**, in Import mode, with BigQuery native SQL ([powerbi/sql/](powerbi/sql/)).

| Page | Question it answers | Main sources |
|---|---|---|
| Ads Overview | Where does the budget go, and what does it bring back? (spend, CPI, ROAS by platform, country, breakdown) | `gold.fact_ad` |
| Ads Optimization | Which ads to pause or scale; which audiences and creatives work? (top 5 best / worst ads per platform, min spend chosen by the viewer) | `gold.fact_ad` |
| Engagement & Retention | Do players come back, and where do they get stuck? (DAU, retention by install week, level win rate and drop-off) | `gold.event_session_start`, `event_level_start`, `event_level_end` |
| Monetization & User Value | Where does the money come from, from whom? (IAP vs ad revenue, ARPDAU, observed LTV, RFM, top 1% check) | `gold.event_in_app_purchase`, `event_ad_impression` |

Model: a star schema. Facts `fact_ad`, `session_start`, `level_start`, `level_end`, `in_app_purchase`, `ad_impression`; dimensions `DimDate`, `dim_user` (install week, RFM segment, top 1% flag), `DimLevel`. GA4 events stay in separate tables (different columns), joined through `dim_user` and `DimDate`. Ads and GA4 share only `DimDate`: they are never joined on users.

Metric definitions: conversions = purchases (installs apart); CPI = spend / installs; CPA = spend / purchases; ROAS = purchase value reported by the ad platform / spend; ARPDAU = (IAP + ad revenue) / active user-days; DAU = users with a `session_start`.

**Open it** (Power BI Desktop, Windows):
1. Open `powerbi/BP2_Dashboard.pbip`.
2. **Refresh**. When asked, sign in to **Google BigQuery** with a Google account that can read `potent-cedar-502509-i1`, then allow the native queries to run.
3. A full refresh reads about 155 MB.

