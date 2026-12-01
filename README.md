# Big Project 2 | Solution — Hướng dẫn lấy API số liệu quảng cáo từ 3 Ads API

`Big Project 2 | Solution.ipynb` gồm 3 phần:

* **Phần 1 (chỉ đọc):** giải thích marketing và API bằng lời đơn giản: UA, cây 4 tầng, các con số (CTR, CPI, ROAS...),
  breakdown theo ngày/nước, số về muộn (attribution window 3 ngày), API / token / rate limit, ba "tính cách" của 3 nền tảng.
* **Phần 2 (code):** lấy số từ Meta, TikTok, Google Ads; gộp thành một bảng; trả lời 3 câu hỏi mẫu của đề; tạo
  `fact_campaign` / `fact_adset` / `fact_ad`; so với Ads Manager; lấy lại 3 ngày gần nhất; xem thử 3 kiểu lỗi.
  **Trước mỗi ô code có 2 câu hỏi:** *Block code này lấy data gì?* và *Cho câu hỏi gì?*
* **Phần 3:** bước tiếp theo (Airflow, BigQuery) và checklist tự kiểm tra.
