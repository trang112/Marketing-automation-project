import os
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
    latest_date = requests.get(health_url, timeout=30).json()["latest_report_date"]
    END   = date.fromisoformat(latest_date)       
    print("\nLatest date of",platform,"is", END)
    return END

def date_range(platform, since=None, until=None):
    """Ads: the date range of one platform, with the latest date from its /health.
    The checks and the default window live in common/dates.py (shared with the other DAGs).
    """
    return dates.date_range(platform, since, until, end=check_latest_date(platform))
