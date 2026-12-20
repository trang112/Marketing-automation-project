import json, time
from datetime import datetime, timezone

import pandas as pd      # library for working with tables
from extract_ads.common import META_BASE, META_TOKEN, check_env, date_range, send

FIELDS = "account_id,campaign_id,campaign_name,adset_id,adset_name,ad_id,ad_name,spend,impressions,clicks,actions,action_values"

def get_action(actions, name):
    """Find the item in actions whose action_type = name and return its value as a number.
    Not found (or actions is empty/None) -> 0.
    """
    for a in actions or []:
        if a["action_type"] == name:
            return float(a["value"])
    return 0 # make sure a missing action is recorded as 0, not None or NaN

def meta_get(url, params):
    """Send a GET request to Meta and return the JSON body.
    Meta answers every error with HTTP 400 + {"error": {"code": ...}}: read the code, not the status.
    17 = rate limit (60 requests/minute): wait 60 seconds and retry. Any other code (190 token,
    100 parameter) does not pass by itself: raise. Timeouts and HTTP 5xx are retried by send().
    """
    while True:
        body = send("GET", url, params=params).json()
        if "error" not in body:
            return body                                  # success
        if body["error"]["code"] == 17:                  # 17 = too many requests
            print("Meta: too many requests, waiting 60 seconds before retrying...")
            time.sleep(60)
            continue
        raise Exception("Meta returned an error: " + str(body["error"]))   # other errors -> stop and fix the request

def get_meta_accounts():
    """Get all Meta ad accounts this token can access (each has id, account_id, name)."""
    return meta_get(f"{META_BASE}/me/adaccounts",
                    {"access_token": META_TOKEN, "fields": "id,account_id,name", "limit": 500})["data"]


def get_meta(since=None, until=None):
    """Get Meta data per ad, per day, per country for every ad account.
    Steps: check env -> pick the date range -> get accounts -> follow paging.next for each account.
    No dates: the last 7 days up to Meta's latest report date. Both dates (YYYY-MM-DD): backfill.
    """
    check_env("meta")
    dr = date_range("meta", since, until)
    rows = []
    meta_accounts = get_meta_accounts()
    for account in meta_accounts:
        previous = len(rows)
        url = f"{META_BASE}/{account['id']}/insights"
        params = {
                "access_token": META_TOKEN,
                "level": "ad",
                "fields": FIELDS,
                "time_range": json.dumps({"since": dr["since"], "until": dr["until"]}),
                "time_increment": 1,
                "breakdowns": "country",
                "limit": 500,
            }
        while url:
            print(f"\nFetching Meta data for {account['name']} ({account['id']})")
            body = meta_get(url, params)
            for row in body.get("data", []):
                rows.append({
                    "report_date": row["date_start"],
                    "platform": "meta",
                    "account_id": account["account_id"],
                    "account_name": account["name"],
                    "campaign_id": row["campaign_id"],
                    "campaign_name": row["campaign_name"],
                    "adset_id": row["adset_id"],
                    "adset_name": row["adset_name"],
                    "ad_id": row["ad_id"],
                    "ad_name": row["ad_name"],
                    "country_code": row["country"],
                    "spend": float(row.get("spend", 0)),
                    "impressions": int(row.get("impressions", 0)),
                    "clicks": int(row.get("clicks", 0)),
                    "install": int(get_action(row.get("actions"), "mobile_app_install")),
                    "purchase": int(get_action(row.get("actions"), "app_custom_event.fb_mobile_purchase")),
                    "purchase_value": get_action(row.get("action_values"), "app_custom_event.fb_mobile_purchase"),
                })
            url = body.get("paging", {}).get("next")
            params = None
        print(f"Fetched {len(rows)-previous} rows of Meta data for {account['name']} ({account['id']})")
    df_meta = pd.DataFrame(rows)
    df_meta["extracted_at"] = datetime.now(timezone.utc)
    return df_meta


def get_meta_totals(since, until):
    """Account totals per day, straight from the API (level=account), for check_api in the DAG.
    Return (totals, rows): totals = [{"account_id", "report_date", "spend", "impressions"}, ...];
    rows = None: Meta gives no count of the rows a request has.
    """
    totals = []
    for account in get_meta_accounts():
        url = f"{META_BASE}/{account['id']}/insights"
        params = {
                "access_token": META_TOKEN,
                "level": "account",
                "fields": "spend,impressions",
                "time_range": json.dumps({"since": since, "until": until}),
                "time_increment": 1,
                "limit": 500,
            }
        while url:
            body = meta_get(url, params)
            for row in body.get("data", []):
                totals.append({"account_id": account["account_id"],
                               "report_date": row["date_start"],
                               "spend": float(row.get("spend", 0)),
                               "impressions": int(row.get("impressions", 0))})
            url = body.get("paging", {}).get("next")
            params = None
    return totals, None


if __name__ == "__main__":
    df_meta = get_meta("2026-11-28", "2026-11-28")   # test run for 1 day; remove the dates to get the last 7 days
    print(df_meta.shape)
    print(df_meta.head())
