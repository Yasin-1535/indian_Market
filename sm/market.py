"""NSE clock in IST (hours, holidays) and plain HTTP helpers shared by the app."""
import http.cookiejar
import json
import os
import shutil
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

IST = ZoneInfo("Asia/Kolkata")
UA = {"User-Agent": "Mozilla/5.0"}
NSE_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
NSE_HOME = "https://www.nseindia.com/market-data/live-equity-market"
NSE_HEADERS = {
    "User-Agent": NSE_UA,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": NSE_HOME,
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
}
_NSE_LOCK = threading.Lock()
_NSE_JAR = http.cookiejar.CookieJar()
_NSE_OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(_NSE_JAR))
_NSE_COOKIE_TS = {"t": 0.0}

_ROOT = Path(__file__).resolve().parent.parent
SEED = _ROOT / "seed"
DATA = Path(
    os.environ.get("MARKETLAB_DATA_DIR")
    or (str(Path(tempfile.gettempdir()) / "marketlab_data") if os.environ.get("VERCEL") else str(_ROOT / "data"))
)
DATA.mkdir(parents=True, exist_ok=True)
if os.environ.get("VERCEL") and SEED.exists():
    for _sf in SEED.glob("*.json"):
        _dst = DATA / _sf.name
        if not _dst.exists():
            try:
                shutil.copy2(_sf, _dst)
            except Exception:
                pass
HOLI = DATA / "holidays.json"


def get(url, timeout=20):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def get_json(url, timeout=20):
    return json.loads(get(url, timeout))


def _refresh_nse_cookies(timeout=15):
    req = urllib.request.Request(
        NSE_HOME,
        headers={
            **NSE_HEADERS,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        },
    )
    with _NSE_OPENER.open(req, timeout=timeout) as r:
        r.read()
    _NSE_COOKIE_TS["t"] = time.time()


def nse_get_json(url, timeout=15):
    """Fetch an NSE JSON endpoint using a persistent session-cookie jar, refreshing cookies on 401/403."""
    with _NSE_LOCK:
        if time.time() - _NSE_COOKIE_TS["t"] > 600:
            try:
                _refresh_nse_cookies(timeout)
            except Exception:
                pass
        for attempt in range(2):
            try:
                req = urllib.request.Request(url, headers=NSE_HEADERS)
                with _NSE_OPENER.open(req, timeout=timeout) as r:
                    return json.loads(r.read())
            except urllib.error.HTTPError as e:
                if e.code in (401, 403) and attempt == 0:
                    _refresh_nse_cookies(timeout)
                    continue
                raise


def parse_nse_ts(ts_str):
    """Parse NSE header timestamp strings (IST) into UTC epoch seconds, or 0.0 if missing."""
    if not ts_str:
        return 0.0
    s = str(ts_str).strip()
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M"):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=IST).timestamp()
        except ValueError:
            pass
    return 0.0


def holidays():
    """NSE trading holidays from NSE's public list, refreshed once a week."""
    try:
        d = json.loads(HOLI.read_text())
        if time.time() - d["fetched"] < 7 * 86400:
            return set(d["days"])
    except Exception:
        d = None
    try:
        rows = get_json("https://www.nseindia.com/api/holiday-master?type=trading", 15).get("CM", [])
        days = sorted({datetime.strptime(r["tradingDate"], "%d-%b-%Y").date().isoformat() for r in rows})
        HOLI.write_text(json.dumps({"days": days, "fetched": time.time()}))
        return set(days)
    except Exception:
        return set(d["days"]) if d else set()


def now_ist():
    return datetime.now(IST)


def is_trading_day(d, hol=None):
    return d.weekday() < 5 and d.isoformat() not in (hol if hol is not None else holidays())


def market_status(t=None):
    t = t or now_ist()
    m = t.hour * 60 + t.minute
    if not is_trading_day(t.date()):
        return "closed"
    if m < 555:
        return "pre-open" if m >= 540 else "closed"
    return "open" if m < 930 else "closed"


def is_open():
    return market_status() == "open"


def session_minutes(idx):
    """Minutes since 09:15 IST for a UTC index, and each bar's IST date."""
    lt = idx.tz_convert(IST)
    return (lt.hour - 9) * 60 + lt.minute - 15, pd.Index(lt.date)


def minute_now():
    t = now_ist()
    return t.hour * 60 + t.minute - 555
