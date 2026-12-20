# Nhật ký vận hành 7 ngày (21/12 → 27/12/2026)

Mỗi ngày lúc **09:00** (sau khi 3 DAG đã chạy: ads 07:20, Firebase 07:30, ops_monitoring 08:30) làm 3 việc:

1. **Xem DAG**: Airflow UI (grid view) và kênh Discord. Ghi trạng thái từng DAG. Có trigger tay thì ghi lý do.
2. **Đối soát với Ads Manager** (https://ads-manager.huydata.com): so `gold.fact_ad` với Ads Manager cho **report date mới nhất** của từng nền tảng (ngày `until` trong tin Discord của DAG ads).
3. **Ghi nhật ký**: điều thấy được, điều học được. Có sự cố thì viết incident report (mẫu ở cuối file) và thêm dòng vào mục "Runbook" của README nếu là lỗi mới.

## Cách đối soát

- Trên Ads Manager: mở trang từng nền tảng, chọn khoảng ngày = report date đó, **Data as reported on = hôm nay** (ngày DAG đã lấy số), bấm **Copy totals**.
- `spend`, `impressions`, `clicks` chốt ngay khi report date có mặt, nên **phải bằng nhau tuyệt đối**.
- `installs`, `purchases` còn tăng trong 3 ngày (attribution window). Với "Data as reported on" = ngày DAG chạy thì cũng phải khớp. Nếu lệch, kiểm tra lại ngày đã chọn trước khi coi là sự cố.
- Lấy số từ gold bằng câu SQL dưới (BigQuery console, thay ngày):

```sql
SELECT platform,
       SUM(spend_usd)   AS spend_usd,
       SUM(impressions) AS impressions,
       SUM(clicks)      AS clicks,
       SUM(installs)    AS installs,
       SUM(purchases)   AS purchases
FROM `potent-cedar-502509-i1.gold.fact_ad`
WHERE report_date = '2026-12-20'          -- report date cần đối soát
GROUP BY platform
ORDER BY platform;
```

Muốn so theo từng tài khoản thì thêm `account_id` vào `SELECT` và `GROUP BY`.

---

## Ngày 1: 21/12/2026 (thứ Hai)

**Trạng thái DAG**

| DAG | Trạng thái | Thời gian chạy | Ghi chú |
|---|---|---|---|
| ads_combined_ingest_transform | | | |
| firebase_ingest_transform | | | |
| ops_monitoring | | | |

**Đối soát Ads Manager** (report date: ..., Data as reported on: 21/12)

| Nền tảng | Chỉ số | Ads Manager | gold.fact_ad | Chênh lệch |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | | | |
| TikTok | spend / impressions / clicks / installs / purchases | | | |
| Google | spend / impressions / clicks / installs / purchases | | | |

**Nhật ký**: ...

**Sự cố**: không có / link tới incident bên dưới

---

## Ngày 2: 22/12/2026 (thứ Ba)

(cùng mẫu như Ngày 1)

## Ngày 3: 23/12/2026 (thứ Tư)

## Ngày 4: 24/12/2026 (thứ Năm)

## Ngày 5: 25/12/2026 (thứ Sáu)

## Ngày 6: 26/12/2026 (thứ Bảy)

## Ngày 7: 27/12/2026 (Chủ nhật)

---

## Tổng kết đối soát 7 ngày × 3 nền tảng

| Report date | Meta | TikTok | Google |
|---|---|---|---|
| | ✅ / ❌ | | |

---

## Incident report (mẫu, mỗi sự cố một mục)

### INC-01: <tên ngắn> (dd/mm/yyyy)

| Mục | Nội dung |
|---|---|
| Phát hiện lúc | giờ, qua đâu (Discord / Airflow / đối soát) |
| Hiện tượng | task nào đỏ, thông báo lỗi |
| Ảnh hưởng | bảng / ngày nào bị thiếu hoặc sai, gold có kịp 08:30 không |
| Nguyên nhân | |
| Cách xử lý | đã làm gì (clear task, backfill, sửa code, PR số ...) |
| Trigger tay? | có / không, lý do |
| Phòng tránh | sửa gì để không lặp lại |
