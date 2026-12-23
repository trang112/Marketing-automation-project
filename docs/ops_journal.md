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
| ads_combined_ingest_transform (lượt 1) | ✅ success | 06:00:01 → 06:02:13 | Theo lịch cũ 06:00. API chưa có ngày 20/12, nên report date chỉ tới 19/12 |
| ads_combined_ingest_transform (lượt 2) | ✅ success (1 retry) | 08:38:26 → 08:50:32 | Lượt 07:20 của lịch mới, tạo muộn vì code mới lên VM lúc 08:38. Report date 14/12 → 20/12. Xem INC-01 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:33 | Chạy theo lịch, 6/6 task xong ngay lần đầu. Ngày 15/12 → 21/12 |
| ops_monitoring | ✅ success | 10:45:15 → 10:45:53 | Lượt 08:30, chạy muộn vì DAG mới còn paused, đến 10:45 mới unpause |

Airflow ghi cả 4 lượt là `scheduled`, không có lượt `manual`.

**Đối soát Ads Manager** (report date: 20/12, Data as reported on: 21/12)

| Nền tảng | Chỉ số | Ads Manager | gold.fact_ad | Chênh lệch |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | chưa điền | 22,174.72 / 3,450,793 / 22,942 / 5,259 / 234 | |
| TikTok | spend / impressions / clicks / installs / purchases | chưa điền | 13,784.35 / 3,382,351 / 18,050 / 3,151 / 129 | |
| Google | spend / impressions / clicks / installs / purchases | chưa điền | 14,322.54 / 3,165,954 / 26,565 / 3,885 / 146 | |

Số gold ở trên là của lúc 12:00 ngày 21/12, lấy lại bằng time travel của BigQuery (`FOR SYSTEM_TIME AS OF`), vì lượt chạy 22/12 đã cập nhật installs và purchases.

**Nhật ký**:

- **Ads (lượt 2)**: số dòng API = bronze = silver = gold (Meta 4,033, TikTok 3,066, Google 2,611), không trùng khóa. Tổng spend 7 ngày theo API là 311,711.30 USD, bằng đúng gold; impressions cũng khớp (62,348,288).
- **Firebase**: bronze khớp nguồn ở cả 7 ngày. Silver bỏ 109 event GA4 gửi trùng (8 của ngày 15/12, 20 của ngày 16/12, 81 của ngày 20/12).
- **Data contract 08:30**: Firebase kịp, **ads trễ**. Lúc 08:30 gold ads mới tới 19/12, đến khoảng 08:50 mới có 20/12. Bảng `ops.gold_sla` vẫn ghi `on_time = true` cho ngày này vì nó kiểm tra lúc 10:45.
- **Chi phí BigQuery**: 4.62 GB (Firebase 3.61, ads 0.65 vì chạy 2 lượt, job không gắn nhãn 0.27, ops 0.09), dưới ngưỡng 30 GB/ngày.
- **Attribution window**: từ 21/12 sang 22/12, installs của report date 20/12 tăng (Meta 5,259 → 5,660), còn spend, impressions và clicks giữ nguyên, đúng như thiết kế.
- **Điều học được**: DAG xanh chưa chắc đã đúng hạn. Phải xem cả giờ chạy và report date mới nhất trong gold.

**Sự cố**: [INC-01](#inc-01-gold-ads-trễ-hạn-0830-vì-deploy-21122026)

---

## Ngày 2: 22/12/2026 (thứ Ba)

**Trạng thái DAG**

| DAG | Trạng thái | Thời gian chạy | Ghi chú |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:00 → 07:21:52 | Chạy theo lịch, 12/12 task xong ngay lần đầu. Report date 15/12 → 21/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:57 | Chạy theo lịch, 6/6 task xong ngay lần đầu. Ngày 16/12 → 22/12 |
| ops_monitoring | ✅ success | 08:30:00 → 08:30:15 | Chạy theo lịch, 3/3 task xong ngay lần đầu. Gold đủ ngày mới nhất của cả 4 nguồn |

Không trigger tay, không retry.

**Đối soát Ads Manager** (report date: 21/12, Data as reported on: 22/12)

| Nền tảng | Chỉ số | Ads Manager | gold.fact_ad | Chênh lệch |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 17,790.83 / 2,795,783 / 18,774 / 4,352 / 180 | 17,790.83 / 2,795,783 / 18,774 / 4,352 / 180 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 11,280.16 / 2,774,860 / 14,892 / 2,578 / 95 | 11,280.16 / 2,774,860 / 14,892 / 2,578 / 95 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 12,106.25 / 2,617,527 / 22,251 / 3,219 / 121 | 12,106.25 / 2,617,527 / 22,251 / 3,219 / 121 | 0 / 0 / 0 / 0 / 0 |

Số gold ở trên lấy lúc 05:50 ngày 23/12, trước lượt chạy 07:20, nên vẫn là số của lượt chạy 22/12.

**Nhật ký**:

- **Ads**: số dòng API = bronze = silver = gold (Meta 4,031, TikTok 3,066, Google 2,611), không trùng khóa. Tổng spend 7 ngày theo API là 311,268.05 USD, bằng đúng gold; impressions cũng khớp (62,277,333).
- **Firebase**: bronze khớp nguồn ở cả 7 ngày. Silver bỏ 109 event GA4 gửi trùng (20 của ngày 16/12, 81 của ngày 20/12, 8 của ngày 22/12). 25 bảng gold khớp silver.
- **Chi phí BigQuery**: 3.98 GB trong ngày 22/12 (Firebase 3.59, ads 0.32, ops 0.07), dưới ngưỡng cảnh báo 30 GB/ngày.
- **Spend ngày 21/12 giảm so với 20/12**: Meta -19.8%, TikTok -18.2%, Google -15.5%. Đây là nhịp Chủ nhật → thứ Hai: 3 tuần trước cũng giảm 14–21%, và cả 30 tài khoản đều có số. Không phải thiếu dữ liệu.
- **Hạ tầng**: tạo VM thứ 2 (`monitoring-grafana`) cho Prometheus + Grafana. VM này đọc được BigQuery bằng service account gắn vào máy, không cần file key. Chưa cài Docker. Không đụng tới VM Airflow.
- **Điều học được**: thấy spend giảm mạnh thì so với cùng thứ của các tuần trước, đừng chỉ so với hôm qua.

**Sự cố**: không có

---

## Ngày 3: 23/12/2026 (thứ Tư)

**Trạng thái DAG**

| DAG | Trạng thái | Thời gian chạy | Ghi chú |
|---|---|---|---|
| ads_combined_ingest_transform | ✅ success | 07:20:00 → 07:22:01 | Chạy theo lịch, 12/12 task xong ngay lần đầu. Report date 16/12 → 22/12 |
| firebase_ingest_transform | ✅ success | 07:30:00 → 07:35:54 | Chạy theo lịch, 6/6 task xong ngay lần đầu. Ngày 17/12 → 23/12 |
| ops_monitoring | ✅ success | 08:30:00 → 08:30:22 | Chạy theo lịch, 3/3 task xong ngay lần đầu. Gold đủ ngày mới nhất của cả 4 nguồn |

Không trigger tay, không retry.

**Đối soát Ads Manager** (report date: 22/12, Data as reported on: 23/12)

| Nền tảng | Chỉ số | Ads Manager | gold.fact_ad | Chênh lệch |
|---|---|---|---|---|
| Meta | spend / impressions / clicks / installs / purchases | 17,705.54 / 2,780,537 / 18,626 / 4,280 / 161 | 17,705.54 / 2,780,537 / 18,626 / 4,280 / 161 | 0 / 0 / 0 / 0 / 0 |
| TikTok | spend / impressions / clicks / installs / purchases | 11,135.08 / 2,720,813 / 14,489 / 2,540 / 96 | 11,135.08 / 2,720,813 / 14,489 / 2,540 / 96 | 0 / 0 / 0 / 0 / 0 |
| Google | spend / impressions / clicks / installs / purchases | 12,132.85 / 2,654,220 / 22,390 / 3,172 / 130 | 12,132.85 / 2,654,220 / 22,390 / 3,172 / 130 | 0 / 0 / 0 / 0 / 0 |

Số gold ở trên lấy lúc 09:46 ngày 23/12, sau lượt chạy 07:20.

**Nhật ký**:

- **Ads**: số dòng API = bronze = silver = gold (Meta 4,029, TikTok 3,066, Google 2,611), không trùng khóa. Tổng spend 7 ngày theo API là 310,582.98 USD, bằng đúng gold; impressions cũng khớp (62,157,307).
- **Spend ngày 22/12 gần như không đổi so với 21/12**: Meta -0.5%, TikTok -1.3%, Google +0.2%.
- **Firebase**: bronze khớp nguồn ở cả 7 ngày. Silver bỏ 107 event GA4 gửi trùng (81 của ngày 20/12, 8 của ngày 22/12, 18 của ngày 23/12). 25 bảng gold khớp silver.
- **Chi phí BigQuery** (tính đến 09:46): 3 DAG dùng 3.94 GB (Firebase 3.55, ads 0.32, ops 0.07), dưới ngưỡng 30 GB/ngày. Grafana dùng thêm 0.52 GB trong lúc dựng dashboard. Phần này không có trong `ops.cost_monitoring`, vì bảng đó chỉ tính job của service account chạy pipeline.
- **Hạ tầng**: Prometheus + Grafana chạy trên VM2, 2 exporter (node-exporter, cAdvisor) chạy trên VM1, cả 3 target đều UP. Có 2 dashboard (VM & Containers, Pipeline & BigQuery cost) và 5 luật cảnh báo gửi về kênh Discord riêng.
- **Deploy**: PR monitoring merge lúc 09:30, sau khi 3 DAG đã xong. CD tạo lại các container Airflow lúc khoảng 09:33, sau đó cả 7 container đều healthy.
- **Lỗi luật cảnh báo**: luật "Airflow container stopped" đếm sai lúc deploy (8, rồi 12–13 thay vì 7), nên có thể che mất một container chết thật. Đã sửa trên nhánh `fix-airflow-container-alert` (commit `e161c0f`), chưa merge, VM2 vẫn chạy luật cũ.
- **Điều học được**: cảnh báo cũng phải được kiểm tra bằng số liệu thật, nhất là lúc deploy. Cảnh báo im lặng chưa chắc là mọi thứ đều ổn.

**Sự cố**: không có

---

## Ngày 4: 24/12/2026 (thứ Năm)

## Ngày 5: 25/12/2026 (thứ Sáu)

## Ngày 6: 26/12/2026 (thứ Bảy)

## Ngày 7: 27/12/2026 (Chủ nhật)

---

## Tổng kết đối soát 7 ngày × 3 nền tảng

| Report date | Meta | TikTok | Google |
|---|---|---|---|
| 20/12 | | | |
| 21/12 | ✅ | ✅ | ✅ |
| 22/12 | ✅ | ✅ | ✅ |

---

## Incident report (mẫu, mỗi sự cố một mục)

### INC-XX: <tên ngắn> (dd/mm/yyyy)

| Mục | Nội dung |
|---|---|
| Phát hiện lúc | giờ, qua đâu (Discord / Airflow / đối soát) |
| Hiện tượng | task nào đỏ, thông báo lỗi |
| Ảnh hưởng | bảng / ngày nào bị thiếu hoặc sai, gold có kịp 08:30 không |
| Nguyên nhân | |
| Cách xử lý | đã làm gì (clear task, backfill, sửa code, PR số ...) |
| Trigger tay? | có / không, lý do |
| Phòng tránh | sửa gì để không lặp lại |

### INC-01: Gold ads trễ hạn 08:30 vì deploy (21/12/2026)

| Mục | Nội dung |
|---|---|
| Phát hiện lúc | 23/12, khi xem lại lịch sử chạy để ghi nhật ký. ops_monitoring không báo, vì lúc 08:30 ngày 21/12 DAG này chưa chạy |
| Hiện tượng | Lượt ads 07:20 đến 08:38:26 mới bắt đầu. Task `resolve_run_date` lần 1 fail lúc 08:43:36: "Task did not emit heartbeat within time limit (300 seconds)". Lần 2 chạy lúc 08:48:38 và thành công |
| Ảnh hưởng | `gold.fact_campaign`, `fact_adset`, `fact_ad` thiếu ngày 20/12 lúc 08:30, có đủ khoảng 08:50 (trễ khoảng 20 phút). Firebase không bị ảnh hưởng, không có số nào sai |
| Nguyên nhân | (1) Code đổi lịch ads từ 06:00 sang 07:20 được merge lúc 08:37, sau giờ 07:20. Lượt 06:00 theo lịch cũ chạy khi API chưa có ngày 20/12. (2) Chính lần deploy đó tạo lại các container Airflow lúc task đầu tiên đang chạy, nên task bị ngắt và phải chờ retry |
| Cách xử lý | Không phải làm gì: Airflow tự tạo lượt 07:20 khi nhận lịch mới, rồi tự retry |
| Trigger tay? | Không |
| Phòng tránh | Đổi lịch DAG thì deploy từ tối hôm trước, trước giờ chạy mới. Trước khi deploy, kiểm tra không có task nào đang chạy. DAG mới phải unpause ngay sau khi deploy |
