import json, re, time
from datetime import datetime, timezone

import pandas as pd      # library for working with tables
from extract_ads.common import TIKTOK_BASE, TIKTOK_TOKEN, check_env, date_range, send

TIKTOK_HEADERS = {"Access-Token": TIKTOK_TOKEN}
TT_DIMENSIONS = json.dumps(["ad_id", "stat_time_day", "country_code"])
TT_METRICS = json.dumps(["campaign_id", "campaign_name", "adgroup_id", "adgroup_name", "ad_name",
                         "spend", "impressions", "clicks", "conversion", "purchase", "total_purchase_value"])

def tiktok_get(path, params=None):
    """Send a GET request to a TikTok API path and return the "data" part of the response.
    TikTok always returns HTTP 200, so check "code" in the body: 0 = success.
    40100 = rate limit (60 requests/minute): wait the seconds given in the message (max 60) and retry.
    Any other code (40001 parameter, 40002 advertiser, 40105 token) does not pass by itself: raise.
    Timeouts and HTTP 5xx are retried by send().
    """
    while True:
        tiktok = send("GET", f"{TIKTOK_BASE}{path}", params=params, headers=TIKTOK_HEADERS).json()
        if tiktok["code"] == 0:
            return tiktok["data"]
        if tiktok["code"] == 40100:
            seconds = re.findall(r"\d+", tiktok.get("message", ""))
            wait = min(int(seconds[0]), 60) if seconds else 60
            print(f"TikTok: too many requests, waiting {wait} seconds before retrying...")
            time.sleep(wait)
            continue
        raise Exception(f"TikTok returned an error: {tiktok['code']} - {tiktok['message']} "
                        f"(request_id {tiktok.get('request_id')})")   # other errors -> stop and fix the request

def get_tiktok_accounts():
    """Get all TikTok advertiser accounts this token can access (each has advertiser_id, advertiser_name)."""
    return tiktok_get("/oauth2/advertiser/get/")['list']

def get_tiktok(since=None, until=None):
    """Get TikTok data per ad, per day, per country for every advertiser account.
    Steps: check env -> pick the date range -> get accounts -> fetch every page of each account.
    No dates: the last 7 days up to TikTok's latest report date. Both dates (YYYY-MM-DD): backfill.
    """
    check_env("tiktok")
    dr = date_range("tiktok", since, until)
    rows = []
    tiktok_accounts = get_tiktok_accounts()
    for account in tiktok_accounts:
        previous = len(rows)
        page = 1
        while True:
            print(f"\nFetching TikTok data for {account['advertiser_name']} ({account['advertiser_id']}) page {page}")
            tiktok = tiktok_get("/report/integrated/get/", {
                    "advertiser_id": account['advertiser_id'],
                    "report_type": "BASIC",
                    "data_level": "AUCTION_AD",
                    "dimensions": TT_DIMENSIONS,
                    "metrics": TT_METRICS,
                    "start_date": dr["since"],
                    "end_date": dr["until"],
                    "page": page,
                    "page_size": 1000,
        })
            for row in tiktok.get("list", []):
                d, m = row["dimensions"], row["metrics"]
                rows.append({
                    "report_date": d["stat_time_day"][:10],
                    "platform": "tiktok",
                    "account_id": account['advertiser_id'],
                    "account_name": account["advertiser_name"],
                    "campaign_id":m["campaign_id"],
                    "campaign_name": m["campaign_name"],
                    "adset_id": m["adgroup_id"],
                    "adset_name": m["adgroup_name"],
                    "ad_id": d["ad_id"],
                    "ad_name": m["ad_name"],
                    "country_code": d["country_code"],
                    "spend": float(m.get("spend", 0)),
                    "impressions": int(m.get("impressions", 0)),
                    "clicks": int(m.get("clicks", 0)),
                    "install": int(m.get("conversion", 0)),
                    "purchase": int(m.get("purchase", 0)),
                    "purchase_value": float(m.get("total_purchase_value", 0)),
                })
            if page >= tiktok["page_info"]["total_page"]:
                break
            page += 1
        print(f"Fetched {len(rows) - previous} rows of TikTok data for {account['advertiser_name']} ({account['advertiser_id']})")
    df_tiktok = pd.DataFrame(rows)
    df_tiktok["extracted_at"] = datetime.now(timezone.utc)
    return df_tiktok


def get_tiktok_totals(since, until):
    """Account totals per day, straight from the API (data_level AUCTION_ADVERTISER), for check_api in the DAG.
    Return (totals, rows): totals = [{"account_id", "report_date", "spend", "impressions"}, ...];
    rows = {account_id: rows of get_tiktok's request} from page_info.total_number (1 row per page asked).
    """
    totals, rows = [], {}
    for account in get_tiktok_accounts():
        params = {
                "advertiser_id": account['advertiser_id'],
                "report_type": "BASIC",
                "start_date": since,
                "end_date": until,
                "page": 1,
        }
        tiktok = tiktok_get("/report/integrated/get/", {**params,
                    "data_level": "AUCTION_ADVERTISER",
                    "dimensions": json.dumps(["advertiser_id", "stat_time_day"]),
                    "metrics": json.dumps(["spend", "impressions"]),
                    "page_size": 1000})                   # 1 row per day: one page is enough
        for row in tiktok.get("list", []):
            totals.append({"account_id": account['advertiser_id'],
                           "report_date": row["dimensions"]["stat_time_day"][:10],
                           "spend": float(row["metrics"].get("spend", 0)),
                           "impressions": int(row["metrics"].get("impressions", 0))})

        # same request as get_tiktok, 1 row per page: only page_info.total_number is needed
        tiktok = tiktok_get("/report/integrated/get/", {**params,
                    "data_level": "AUCTION_AD",
                    "dimensions": TT_DIMENSIONS,
                    "metrics": TT_METRICS,
                    "page_size": 1})
        rows[account['advertiser_id']] = tiktok["page_info"]["total_number"]
    return totals, rows

if __name__ == "__main__":
    df_tiktok = get_tiktok("2026-11-28", "2026-11-28")   # test run for 1 day; remove the dates to get the last 7 days
    print(df_tiktok.shape)
    print(df_tiktok.head())