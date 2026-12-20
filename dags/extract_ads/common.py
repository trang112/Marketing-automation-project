import os
import time
from datetime import date
from pathlib import Path

import requests             
from dotenv import load_dotenv

from common import dates

load_dotenv(Path(__file__).resolve().parents[2] / ".env")

META_BASE   = "https://graph.huydata.com/v21.0"
TIKTOK_BASE = "https://business-api.huydata.com/open_api/v1.3"
GOOGLE_BASE = "https://googleads.huydata.com/v18"

META_TOKEN   = os.environ.get("META_ACCESS_TOKEN", "")
TIKTOK_TOKEN = os.environ.get("TIKTOK_ACCESS_TOKEN", "")
GOOGLE_TOKEN = os.environ.get("GOOGLE_ACCESS_TOKEN", "")
GOOGLE_DEV   = os.environ.get("GOOGLE_DEVELOPER_TOKEN", "")

PLATFORMS = {
    "meta":   {"token" : [("META_ACCESS_TOKEN", META_TOKEN)],
               "health": "https://graph.huydata.com/health"},
    "tiktok": {"token" : [("TIKTOK_ACCESS_TOKEN", TIKTOK_TOKEN)],
               "health": "https://business-api.huydata.com/health"},
    "google": {"token" : [("GOOGLE_ACCESS_TOKEN", GOOGLE_TOKEN),
                          ("GOOGLE_DEVELOPER_TOKEN", GOOGLE_DEV)],
               "health": "https://googleads.huydata.com/health"},
}

RETRY_WAITS = [5, 10, 20, 40, 80]     # seconds to wait before each new try (backoff: x2 each time)


def send(method, url, **kwargs):
    """requests.request + retry with backoff for errors that pass by themselves:
    timeout, lost connection, HTTP 5xx (the server's fault). Waits 5, 10, 20, 40, 80 seconds,
    then raises. Any other response (2xx, 4xx) is returned as it is: each platform reads its own
    error format (Meta: error.code, TikTok: code in a HTTP 200 body, Google: HTTP status).
    The URL is printed without its query string: Meta's paging.next holds the access token.
    """
    where = url.split("?")[0]
    for wait in RETRY_WAITS + [None]:
        try:
            r = requests.request(method, url, timeout=60, **kwargs)
            if r.status_code < 500:
                return r
            problem = f"HTTP {r.status_code}"
        except (requests.Timeout, requests.ConnectionError) as e:
            problem = type(e).__name__
        if wait is None:
            raise Exception(f"{where}: {problem}, still failing after {len(RETRY_WAITS)} retries")
        print(f"{problem} on {where}, retrying in {wait} seconds...")
        time.sleep(wait)


def check_env(platform):
    """Check env in each platform"""
    for name, key in PLATFORMS[platform]["token"]:
        if key == "":
            raise RuntimeError(f"[{platform}] missing {name} -> check file .env")
        else:
            print(f"[{platform}] {name}: OK (with {len(key)} characters)")


def check_latest_date(platform):
    "Ask the server which date is latest"
    health_url= PLATFORMS[platform]["health"]
    latest_date = send("GET", health_url).json()["latest_report_date"]
    END   = date.fromisoformat(latest_date)       
    print("\nLatest date of",platform,"is", END)
    return END

def date_range(platform, since=None, until=None):
    """Ads: the date range of one platform, with the latest date from its /health.
    The checks and the default window live in common/dates.py (shared with the other DAGs).
    """
    return dates.date_range(platform, since, until, end=check_latest_date(platform))
