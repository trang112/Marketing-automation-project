# Big Project 2: Kế hoạch thiết kế (mục tiêu: Super Hard)

## 0. Quyết định đã chốt

- Dữ liệu thô được **chuẩn hoá bằng Python** (code trong `dags/extract_ads/` đã chạy và đã test). Python ghi bảng đã chuẩn hoá vào staging, và ghi thêm payload JSON thô vào bronze.
- Mỗi lần chạy mặc định lấy **rolling D-3**: 3 ngày gần nhất tính đến `latest_report_date` của từng nền tảng. Có thể truyền `run_date_from`/`run_date_to` để backfill.
- Ghi dữ liệu **idempotent**: load vào staging (`WRITE_TRUNCATE`), sau đó `MERGE` vào bảng đích theo khoá.
- Tất cả ID để kiểu `STRING`. `report_date` là `DATE` theo giờ UTC. Tiền để `NUMERIC`, làm tròn 2 chữ số thập phân.
- Mọi bảng đều nằm trong **project GCP của mình**. Bảng GA4 của giảng viên chỉ được đọc, không ghi gì vào đó.

## 1. BigQuery

Các bảng theo ngày đều partition theo `report_date` (hoặc `event_date`) và cluster theo `platform, account_id`.

### Bronze: dữ liệu thô

| Bảng | 1 dòng là | Cột chính |
|---|---|---|
| `bronze.ads_raw_meta` / `_tiktok` / `_google` | 1 record API trả về | report_date, account_id, payload (JSON), extracted_at, run_id |
| `bronze.ga4_events` | 1 event (vẫn dạng nested) | Copy của `events_intraday_YYYYMMDD` |

### Silver: dữ liệu sạch, đúng schema ở mục 3.2.2 của đề

| Bảng | 1 dòng là | Khoá MERGE |
|---|---|---|
| `silver.ads_unified` | 1 ad × 1 ngày × 1 nước × 1 nền tảng | (report_date, platform, ad_id, country_code) |
| `silver.event_first_open`, `event_session_start`, `event_level_start`, `event_level_end`, `event_in_app_purchase`, `event_ad_impression` | 1 event đã flat | (event_date, user_pseudo_id, event_timestamp, event_name) |

Các cột của `ads_unified`: report_date DATE, platform, account_id, account_name, campaign_id, campaign_name, adset_id, adset_name, ad_id, ad_name, country_code, spend_usd NUMERIC, impressions INT64, clicks INT64, installs INT64, purchases INT64, purchase_value_usd NUMERIC, extracted_at TIMESTAMP.

### Gold: phục vụ phân tích và dashboard

| Bảng | 1 dòng là | Dùng cho |
|---|---|---|
| `gold.fact_ad` / `fact_adset` / `fact_campaign` | 1 ad / adset / campaign × 1 ngày × 1 nước | Câu hỏi mẫu của đề, đối soát với Ads Manager |
| `gold.ua_daily` | game × nền tảng × nước × ngày | spend, installs, CPI, CTR, ROAS D0 |
| `gold.user_daily` | game × nước × ngày | DAU, user mới, số session, doanh thu IAP (GA4) |
| `gold.roas_d7_cohort` | ngày cài × nước (× nền tảng) | Doanh thu 7 ngày đầu của nhóm user cài cùng ngày ÷ spend của ngày đó |
| `gold.revenue_compare` | game × ngày × nước | purchase_value_usd (Ads) so với doanh thu IAP (GA4) |
| `gold.mart_dashboard_*` | tuỳ trang dashboard | Bảng phẳng cho Power BI / Looker |

Lưu ý: GA4 chỉ có dữ liệu của Candy Crush Saga, nên `roas_d7_cohort` và `revenue_compare` chỉ tính được cho game này. Cần ghi rõ giới hạn này trong README.

### Ops: phục vụ vận hành

| Bảng | Nội dung |
|---|---|
| `ops.dq_results` | Kết quả từng check: tên check, ngày, pass/fail, giá trị |
| `ops.cost_monitoring` | Dung lượng bị tính phí / chi phí BigQuery theo ngày và theo DAG (từ INFORMATION_SCHEMA.JOBS) |
| `ops.reconciliation` | Số liệu Ads Manager nhập tay mỗi ngày, so với gold |
| `ops.gold_sla` | Giờ gold sẵn sàng, có trước 08:30 hay không |

## 2. Airflow 3 DAG

```
06:00 VN ─┬─ dag_ads_ingest ──────► Asset silver.ads_unified ─┐
          └─ dag_events_flatten ──► Asset silver.event_*  ────┴─► dag_mart_build ─► gold.* ─► SLA check (trước 08:30)
07:00 VN ─── dag_ops_monitoring (cost_monitoring, freshness, alert Discord)
```

- **dag_ads_ingest**: Params `run_date_from`, `run_date_to` (để trống thì chạy rolling D-3). Mỗi nền tảng chạy `extract_{p}` → `load_bronze_{p}` song song, sau đó `stage_ads` → `merge_silver_ads` → `dq_check_ads`. Task extract ghi thẳng vào BigQuery, XCom chỉ truyền số dòng và khoảng ngày.
- **dag_events_flatten**: đọc `events_intraday` từ D-3 đến D-1 (chỉ đọc), rồi đi qua bronze → staging → MERGE vào `silver.event_*`, sau đó chạy DQ.
- **dag_mart_build**: chạy khi cả 2 Asset ở trên đã cập nhật. MERGE các bảng gold cho cửa sổ D-3, riêng `roas_d7_cohort` dùng cửa sổ D-10. Cuối cùng kiểm tra SLA 08:30 và gửi alert Discord nếu trễ.
- **dag_ops_monitoring**: ghi `cost_monitoring`, kiểm tra độ mới của dữ liệu (freshness), cung cấp số liệu cho Grafana.

Các check DQ: mỗi nền tảng × mỗi ngày có hơn 0 dòng; không trùng khoá; spend_usd ≥ 0; clicks ≤ impressions; ID không rỗng; country_code nằm trong 14 nước; tổng spend so với hôm trước không lệch quá X%.

## 3. Cấu trúc thư mục

```
dags/
├── dag_ads_ingest.py, dag_events_flatten.py, dag_mart_build.py, dag_ops_monitoring.py
├── extract_ads/        # common, ads_meta, ads_tiktok, ads_google
├── load/               # bq_client.py
├── user_behavior/      # đọc và flat GA4
└── sql/
    ├── silver/  ads_unified_merge.sql, event_*.sql
    ├── gold/    fact_*.sql, ua_daily.sql, roas_d7_cohort.sql, revenue_compare.sql, mart_*.sql
    └── dq/      ads_checks.sql, events_checks.sql
tests/unit/
docs/
.env.example, docker-compose.yml, .github/workflows/ci.yml, cd.yml
```

## 4. Thứ tự làm

1. [ ] **Normal**: 3 nguồn ads → silver → fact_*, rolling D-3, MERGE, DQ, CI/CD.
2. [ ] Deploy lên VM và bắt đầu **7 ngày chạy theo lịch** sớm nhất có thể.
3. [ ] **Hard**: cost_monitoring, SLA 08:30, VM Prometheus + Grafana, alert Discord.
4. [ ] **Super Hard**: roas_d7_cohort, revenue_compare, các bảng mart, dashboard có trang Insight. Serving API là điểm cộng, làm cuối.

## 5. Việc còn tồn trong code extract

- [ ] Đổi tên cột theo đề: `spend` → `spend_usd`, `install` → `installs`, `purchase` → `purchases`, `purchase_value` → `purchase_value_usd`.
- [ ] `date_range`: đổi mặc định từ 7 ngày (`days=6`) sang rolling D-3 (`days=2`).
- [ ] `ads_tiktok.py`: mã "hỏi quá nhanh" đang là `40001`, notebook mẫu ghi là `40100`.
