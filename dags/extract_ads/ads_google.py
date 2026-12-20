import time
from datetime import datetime, timezone

import pandas as pd      # library for working with tables
from extract_ads.common import GOOGLE_BASE, GOOGLE_TOKEN, GOOGLE_DEV, check_env, date_range, send


GOOGLE_HEADERS = {
    "Authorization": f"Bearer {GOOGLE_TOKEN}",
    "developer-token": GOOGLE_DEV,
    "login-customer-id": "9990001111",
    "Content-Type": "application/json",
}

def google_send(method, url, **kwargs):
    """Send one request to Google Ads and return the JSON body.
    Google uses the HTTP status: 429 = too many requests -> wait Retry-After seconds and retry;
    400 (GAQL), 401 (token), 403 (access) do not pass by themselves -> raise.
    Timeouts and HTTP 5xx are retried by send().
    """
    while True:
        r = send(method, url, headers=GOOGLE_HEADERS, **kwargs)
        if r.status_code == 200:
            return r.json()
        if r.status_code == 429:
            wait = int(r.headers.get("Retry-After", 60))
            print(f"Google: too many requests, waiting {wait} seconds before retrying...")
            time.sleep(wait)
            continue
        raise Exception(f"Google Ads API error: {r.status_code} - {r.text}")

def google_query(customer_id, query, method="searchStream", **extra):
    """Send a GAQL query to one Google Ads customer and return the JSON body
    (searchStream: a list of batches; search: one page, e.g. for totalResultsCount).
    """
    url = f"{GOOGLE_BASE}/customers/{customer_id}/googleAds:{method}"
    return google_send("POST", url, json={"query": query, **extra})

def get_google_name():
    """Get all Google Ads customers this token can access.
    Return (list of customer ids, dict {customer_id: customer name}).
    """
    r = google_send("GET", f"{GOOGLE_BASE}/customers:listAccessibleCustomers")
    google_customers = [x.split('/')[-1] for x in r["resourceNames"]]
    google_names = {}
    for x in google_customers:
        query = f"""
            select
                customer.id,
                customer.descriptive_name
            from customer
        """
        r = google_query(x, query)
        google_names[x] = r[0].get("results")[0]["customer"]["descriptiveName"]
    return google_customers,google_names

def get_google_geo(customer_id):
    """Build the country lookup table {"geoTargetConstants/<id>": "<country code>"}.
    geo_target_constant is shared by every customer, so any customer_id works.
    """
    geo =google_query(customer_id, """
    select
        geo_target_constant.id,
        geo_target_constant.country_code
    from geo_target_constant
    """)
    GEO = {"geoTargetConstants/" + r["geoTargetConstant"]["id"]: r["geoTargetConstant"]["countryCode"]
           for batch in geo for r in batch.get("results", [])}   # loop over every batch, not only the first
    return GEO

def ad_query(since, until):
    """GAQL of get_google_data: one row per ad, per day, per country."""
    return f"""
                select
                    customer.id,
                    customer.descriptive_name,
                    campaign.id,
                    campaign.name,
                    ad_group.id,
                    ad_group.name,
                    ad_group_ad.ad.id,
                    ad_group_ad.ad.name,
                    segments.date,
                    segments.geo_target_country,
                    metrics.cost_micros,
                    metrics.impressions,
                    metrics.clicks,
                    metrics.conversions,
                    metrics.all_conversions,
                    metrics.conversions_value
                from ad_group_ad
                where segments.date between '{since}' and '{until}'
            """

def get_google_data(since=None, until=None):
    """Get Google Ads data per ad, per day, per country for every customer.
    Steps: check env -> pick the date range -> get customers and country table -> query each customer.
    No dates: the last 7 days up to Google's latest report date. Both dates (YYYY-MM-DD): backfill.
    """
    check_env("google")
    dr = date_range("google", since, until)
    google_customers,google_names = get_google_name()
    GEO = get_google_geo(google_customers[0])
    rows = []
    query = ad_query(dr["since"], dr["until"])
    for x in google_customers:
        previous = len(rows)
        r = google_query(x, query)
        for batch in r:                                   # searchStream splits results into batches of up to 1000 rows
            for result in batch.get("results", []):
                rows.append({
                    "report_date": result["segments"]["date"],
                    "platform": "google",
                    "account_id": x,
                    "account_name": result["customer"]["descriptiveName"],
                    "campaign_id": result["campaign"]["id"],
                    "campaign_name": result["campaign"]["name"],
                    "adset_id": result["adGroup"]["id"],
                    "adset_name": result["adGroup"]["name"],
                    "ad_id": result["adGroupAd"]["ad"]["id"],
                    "ad_name": result["adGroupAd"]["ad"]["name"],
                    "country_code": GEO[result["segments"]["geoTargetCountry"]],
                    "spend": int(result.get("metrics", {}).get("costMicros", 0)) / 1_000_000,  # convert micros to currency
                    "impressions": int(result.get("metrics", {}).get("impressions", 0)),
                    "clicks": int(result.get("metrics", {}).get("clicks", 0)),
                    "install": int(result.get("metrics", {}).get("conversions", 0)),
                    "purchase": int(result.get("metrics", {}).get("allConversions", 0) - result.get("metrics", {}).get("conversions", 0)),
                    "purchase_value": float(result.get("metrics", {}).get("conversionsValue", 0)),
                })
        print(f"Fetched {len(rows) - previous} rows of Google data for {google_names[x]} ({x})")
    df_google = pd.DataFrame(rows)
    df_google["extracted_at"] = datetime.now(timezone.utc)
    return df_google


def get_google_totals(since, until):
    """Account totals per day, straight from the API (from customer), for check_api in the DAG.
    Return (totals, rows): totals = [{"account_id", "report_date", "spend", "impressions"}, ...];
    rows = {customer_id: rows of get_google_data's query} from search's totalResultsCount.
    """
    google_customers, _ = get_google_name()
    totals, rows = [], {}
    query = f"""
        select
            customer.id,
            segments.date,
            metrics.cost_micros,
            metrics.impressions
        from customer
        where segments.date between '{since}' and '{until}'
    """
    for x in google_customers:
        for batch in google_query(x, query):
            for result in batch.get("results", []):
                totals.append({"account_id": x,
                               "report_date": result["segments"]["date"],
                               "spend": int(result.get("metrics", {}).get("costMicros", 0)) / 1_000_000,
                               "impressions": int(result.get("metrics", {}).get("impressions", 0))})
        # same query as get_google_data, 1 row per page: only totalResultsCount is needed
        page = google_query(x, ad_query(since, until), method="search",
                            returnTotalResultsCount=True, pageSize=1)
        rows[x] = int(page.get("totalResultsCount", 0))
    return totals, rows

if __name__ == "__main__":
    df_google = get_google_data("2026-11-28","2026-11-28")
    print(df_google.shape)
    print(df_google.head())