"""Date helpers shared by every DAG (ads, Firebase, and later silver / gold).

- date_range(name, since, until, end): the days of a run, checked (default window or backfill).
- every_day(since, until): every day between 2 dates, as YYYY-MM-DD.
- iso(day): '20261201' -> '2026-12-01'.
"""
from datetime import date, datetime, timedelta


def date_range(name, since=None, until=None, end=None):
    """Date range for one source.
    No dates: `end` and the 6 days before. Both dates (YYYY-MM-DD): backfill, checked against `end`.
    name: the source, only used in messages ("meta", "firebase", ...).
    end: the latest date with data (a date). Required: each source finds it its own way
    (ads: the API's /health, see extract_ads/common.py; Firebase: its newest source table).
    """
    if end is None:
        raise ValueError(f"{name}: date_range needs end = the latest date with data")
    today = datetime.now().date()
    if not since and not until:
        last = end
        first = last - timedelta(days=6)
    elif since and until:
        first, last = date.fromisoformat(since), date.fromisoformat(until)
        if first > last:
            raise ValueError(f"run_date_from {first} is after run_date_to {last}: swap them")
        if last > end:
            raise ValueError(f"run_date_to {last} is after {name}'s latest date ({end}): no numbers yet")
    else:
        raise ValueError("fill in both run_date_from and run_date_to, or leave both empty")
    return {"since": first.isoformat(), "until": last.isoformat(),
            "snapshot_date": today.isoformat()}


def every_day(since, until):
    """('2026-11-01', '2026-11-03') -> ['2026-11-01', '2026-11-02', '2026-11-03']."""
    first, last = date.fromisoformat(since), date.fromisoformat(until)
    ls_day = []
    for i in range((last-first).days+1):
        ls_day.append((first + timedelta(days=i)).isoformat())
    return ls_day


def iso(day):
    """'20261201' -> '2026-12-01'."""
    return f"{day[:4]}-{day[4:6]}-{day[6:]}"
