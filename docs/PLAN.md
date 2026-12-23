# Big Project 2: Tiến độ theo cấp (mục tiêu: Super Hard)

Kiến trúc, cách chạy và các check: xem [README.md](../README.md). File này chỉ theo dõi **đã làm gì, còn thiếu gì** so với đề bài.

Ký hiệu: ✅ xong · ⏳ đang làm / chờ đủ ngày · ❌ chưa làm · ➖ bỏ qua (có lý do)

## 1. Normal

| Yêu cầu | Trạng thái | Ở đâu |
|---|---|---|
| 3 nguồn Ads (Meta, TikTok, Google) + toàn bộ event GA4 quan trọng | ✅ | `dags/extract_ads/`, 25 event trong `dags/sql/candycrushsaga_event_table.json` |
| Medallion bronze / silver / gold | ✅ | `dags/sql/` |
| Chạy lại cửa sổ ngày gần nhất + staging + MERGE | ✅ | Mỗi lần chạy lấy lại 7 ngày (đề: D-3). Silver ads: bảng tạm + MERGE. Gold: DELETE + INSERT trong transaction |
| Task kiểm tra chất lượng dữ liệu | ✅ | `check_rows`, `check_api`, các `ASSERT` trong SQL silver / gold |
| Retry / backoff đúng 3 kiểu báo lỗi của 3 API | ✅ | `send()` trong `dags/extract_ads/common.py` + rate limit riêng của từng nền tảng |
| CI/CD GitHub Actions, SSH vào VM | ✅ | `.github/workflows/ci.yml`, `cd.yml` |
| Nhật ký vận hành + đối soát Ads Manager hằng ngày | ⏳ | `docs/ops_journal.md`, 21/12 → 27/12 |

## 2. Hard

| Yêu cầu | Trạng thái | Ở đâu |
|---|---|---|
| `cost_monitoring` (chi phí BigQuery theo ngày / DAG) | ✅ | DAG `ops_monitoring` → `ops.cost_monitoring` |
| Data contract: gold có số trước 08:30 | ✅ | DAG `ops_monitoring` (08:30) → `ops.gold_sla`, trễ thì Discord ❌ |
| Alert Discord | ✅ | `dags/notify/discord.py` |
| VM thứ 2: Prometheus + Grafana, dashboard (VM + container, pipeline + chi phí), alert Discord | ✅ | `monitoring/`, VM `monitoring-grafana` (23/12), README mục 7 |

## 3. Super Hard

| Yêu cầu | Trạng thái | Ghi chú |
|---|---|---|
| Dashboard kinh doanh + trang Insight | ⏳ | Power BI Service, chỉ đưa ảnh + link vào README |
| ROAS D7 cohort, so sánh doanh thu 2 nguồn | ➖ | Campaign của Ads và GA4 là các game khác nhau, không nối được (không có CPI theo campaign), nên số ra không có ý nghĩa. Ghi rõ trong README mục "Known limitations" |
| Serving API (điểm cộng) | ❌ | Không bắt buộc |

## 4. Bắt buộc mọi cấp (minh chứng nộp bài)

| Minh chứng | Trạng thái |
|---|---|
| Repo không có secret trong lịch sử commit | ✅ |
| 7 ngày liên tiếp DAG chạy thành công theo lịch | ⏳ 21/12 → 27/12 |
| Bảng đối soát 7 ngày × 3 nền tảng với Ads Manager | ⏳ `docs/ops_journal.md` |
| Nhật ký vận hành 7 ngày + incident report | ⏳ `docs/ops_journal.md` |
| README có runbook | ✅ README mục "Runbook" |
| Sơ đồ kiến trúc tự vẽ (không phải ASCII) | ❌ Sau tuần vận hành |
| Ảnh: BigQuery, Airflow grid ≥ 7 ngày, VM + `docker compose ps`, GitHub Actions, CD + PR đã merge | ❌ Sau tuần vận hành |
| Ảnh 3 dashboard Grafana + alert | ❌ Sau khi có VM monitoring |
| Mục "Bài học rút ra" (5 điều) | ❌ Sau tuần vận hành |
| Unit test (`tests/unit`) | ❌ Để sau |

## 5. Việc còn lại theo thứ tự

1. 21/12 → 27/12: mỗi ngày 09:00 ghi `docs/ops_journal.md` (xem DAG, đối soát, nhật ký).
2. 21/12: xoá các bảng cũ `gold.event_*_YYYYMMDD` sau khi DAG Firebase chạy xanh với code mới.
3. ~~VM monitoring: Prometheus + Grafana, 3 dashboard, alert.~~ ✅ 23/12
4. Dashboard Power BI Service + trang Insight.
5. Sau 27/12: sơ đồ kiến trúc, ảnh minh chứng, 5 bài học, nộp file Word.
