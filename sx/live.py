"""Live state of the sector map.

- every NSE index (allIndices) every 15 s: today, week, month, year, PE, breadth
- every Nifty 500 stock (NSE market-watch, one call) every 15 s: price, change, volume, value
- the sector indices Yahoo carries, and the stocks of whatever sector or stock is open on the
  page, from Yahoo's batch feed every 5 s (2-3 s behind NSE)
- each sector index's members (NSE market-watch) once an hour
Every 5 minutes the sectors' moves are recorded, so the day can be replayed and each bubble
can show where it was 30 minutes ago."""
import json
import threading
import time
import urllib.parse
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from . import market as M
from . import universe as U
from sm import feed as SM_F
from sm import market as SM_M
from sm import smartapi_ws as WS

SPARK = "https://query2.finance.yahoo.com/v7/finance/spark?symbols={}&range=1d&interval=1m"
DAYS = M.DATA / "days"
DAYS.mkdir(exist_ok=True)
S = {"indices": {}, "stocks": {}, "members": {}, "spark": {}, "focus": [], "focus_until": 0, "day": {"snaps": []},
     "time": None, "errors": 0, "slow_until": 0, "nse_slow_until": 0}
LOCK = threading.Lock()


def all_indices():
    d = SM_M.nse_get_json("https://www.nseindia.com/api/allIndices")
    ts = SM_M.parse_nse_ts(d.get("timestamp"))
    out = {}
    for r in d["data"]:
        f = lambda k: U._f(r.get(k))
        last, wk = f("last"), f("oneWeekAgoVal")
        out[r["index"]] = {"name": r["index"], "last": last, "pct": f("percentChange"), "chg": f("variation"), "prev": f("previousClose"),
                           "w1": round((last / wk - 1) * 100, 2) if last and wk else None, "m1": f("perChange30d"), "y1": f("perChange365d"),
                           "pe": f("pe"), "adv": f("advances"), "dec": f("declines"), "high52": f("yearHigh"), "low52": f("yearLow"),
                           "open": f("open"), "ts": ts}
    return out


def watch(index):
    q = urllib.parse.quote(index)
    res = SM_M.nse_get_json(f"https://www.nseindia.com/api/NextApi/apiClient/marketWatchApi?functionName=getIndicesData&symbol={q}")["data"]
    ts = SM_M.parse_nse_ts(res.get("timestamp"))
    return {r["symbol"]: {"sym": r["symbol"], "ltp": r.get("lastPrice"), "pct": r.get("pChange"), "prev": r.get("previousClose"),
                          "open": r.get("open"), "high": r.get("dayHigh"), "low": r.get("dayLow"), "volume": r.get("totalTradedVolume") or 0,
                          "value_cr": round((r.get("totalTradedValue") or 0) / 1e7, 2), "ffmc": r.get("ffmc") or 0,
                          "high52": r.get("yearHigh"), "low52": r.get("yearLow"), "name": (r.get("companyName") or r["symbol"]).title(), "ts": ts}
            for r in res.get("data", []) if r.get("series") == "EQ"}


def spark(symbols):
    out = {}
    for i in range(0, len(symbols), 20):
        try:
            d = json.loads(M.get(SPARK.format(",".join(urllib.parse.quote(s) for s in symbols[i:i + 20]))))
        except Exception as e:
            S["errors"] += 1
            if "429" in str(e):
                S["slow_until"] = time.time() + 120
                break
            continue
        for res in d["spark"]["result"]:
            r = (res.get("response") or [None])[0]
            if not r or not r.get("timestamp"):
                continue
            m = r["meta"]
            cl = pd.Series(r["indicators"]["quote"][0]["close"], index=pd.to_datetime(r["timestamp"], unit="s", utc=True)).dropna()
            out[res["symbol"]] = {"ltp": m.get("regularMarketPrice"), "prev": m.get("chartPreviousClose"), "time": m.get("regularMarketTime"),
                                  "closes": cl}
        time.sleep(0.08)
    return out


def focus(syms):
    """The page asks for these stocks to be refreshed every few seconds (the open sector or stock)."""
    S["focus"] = [s for s in syms if s in U.U["list"]][:120]
    S["focus_until"] = time.time() + 60


def price(sym):
    """Best live price for a stock: Angel One WS cache first, else freshest between NSE session-cookie feed and 2s Yahoo spark."""
    st = S["stocks"].get(sym) or {}
    if WS.is_connected():
        wt = WS.get_tick(sym)
        if wt and wt.get("ltp"):
            prev = wt.get("prev") or st.get("prev")
            return {**st, "ltp": wt["ltp"], "pct": round((wt["ltp"] / prev - 1) * 100, 2) if prev else st.get("pct"), "live": True}
    try:
        from lab import angel as AN
        k = AN.HUB.get(sym) if AN.STATUS.get("state") == "live" else None
        if k and k.get("ltp"):
            prev = k.get("prev") or st.get("prev")
            return {**st, "ltp": k["ltp"], "pct": round((k["ltp"] / prev - 1) * 100, 2) if prev else st.get("pct"), "live": True}
    except Exception:
        pass
    candidates = []
    if st.get("ltp"):
        candidates.append((float(st.get("ts") or 0), st["ltp"], st.get("pct"), st.get("prev")))
    y = S["spark"].get(sym + ".NS")
    if y and y.get("ltp") and time.time() - (y.get("time") or 0) < 120:
        prev = st.get("prev") or y.get("prev")
        pct = round((y["ltp"] / prev - 1) * 100, 2) if prev else st.get("pct")
        candidates.append((float(y.get("time") or 0), y["ltp"], pct, prev))
    sm_st = SM_F.latest_stock(sym)
    if sm_st and sm_st.get("ltp"):
        candidates.append((float(sm_st.get("ts") or 0), sm_st["ltp"], sm_st.get("pct"), st.get("prev")))
    if not candidates:
        return st
    nse_ts = float(st.get("ts") or 0)
    best_ts, best_ltp, best_pct, _ = max(candidates, key=lambda c: c[0])
    if st.get("ltp") and nse_ts >= best_ts - 3:
        return {**st, "live": True}
    return {**st, "ltp": best_ltp, "pct": best_pct, "live": True}


def index_value(name):
    """An index's level and move, prioritizing Angel One WS cache, then freshest of NSE NextApi/allIndices and 2s Yahoo spark."""
    ix = dict(S["indices"].get(name) or {})
    key = {"NIFTY 50": "NIFTY", "NIFTY BANK": "BANKNIFTY", "NIFTY FINANCIAL SERVICES": "FINNIFTY", "NIFTY MIDCAP SELECT": "MIDCPNIFTY"}.get(name)
    if WS.is_connected() and key:
        wt = WS.get_tick(key)
        if wt and wt.get("ltp") and wt.get("prev"):
            ix.update(last=round(wt["ltp"], 2), pct=round((wt["ltp"] / wt["prev"] - 1) * 100, 2), live=True)
            return ix
    try:
        from lab import angel as AN
        k = AN.HUB.get(key) if key and AN.STATUS.get("state") == "live" else None
        if k and k.get("ltp") and k.get("prev"):
            ix.update(last=round(k["ltp"], 2), pct=round((k["ltp"] / k["prev"] - 1) * 100, 2), live=True)
            return ix
    except Exception:
        pass
    candidates = []
    nse_ts = float(ix.get("ts") or 0)
    if ix.get("last") is not None:
        candidates.append((nse_ts, ix["last"], ix.get("pct")))
    if key in ("NIFTY", "BANKNIFTY"):
        sm_ix = SM_F.latest_index(key)
        if sm_ix and sm_ix.get("ltp") is not None:
            candidates.append((float(sm_ix.get("ts") or 0), sm_ix["ltp"], sm_ix.get("pct")))
    y = U.YAHOO.get(name)
    g = S["spark"].get(y) if y else None
    if g and g.get("ltp") and g.get("prev"):
        candidates.append((float(g.get("time") or 0), round(g["ltp"], 2), round((g["ltp"] / g["prev"] - 1) * 100, 2)))
    if candidates:
        best_ts, best_last, best_pct = max(candidates, key=lambda c: c[0])
        if ix.get("last") is not None and nse_ts >= best_ts - 3:
            ix["live"] = True
        else:
            ix.update(last=best_last, pct=best_pct, live=True)
    return ix


def record():
    """Every 5 minutes: each sector's move, for the replay and the 30-minute tails."""
    m = M.minute_now()
    if not (0 <= m <= 375):
        return
    d = S["day"]
    if d["snaps"] and d["snaps"][-1]["m"] > m - 5:
        return
    snap = {"m": m, "nifty": index_value("NIFTY 50").get("pct"), "sec": {}}
    for sec in U.SECTORS:
        v = index_value(sec["index"]).get("pct")
        if v is not None:
            snap["sec"][sec["name"]] = v
    d["snaps"].append(snap)
    (DAYS / f"{M.now_ist().date()}.json").write_text(json.dumps(d))


def _nse_worker(log=print):
    """Poll NSE allIndices and Nifty 500 quotes with session cookies in the background so 2s fast updates never stall."""
    last = {"idx": 0, "watch": 0, "members": 0}
    while True:
        t0 = time.monotonic()
        try:
            live = M.is_open()
            if WS.is_connected():
                time.sleep(2.0)
                continue
            if time.time() >= S["nse_slow_until"]:
                if time.time() - last["idx"] >= (4 if live else 300):
                    try:
                        S["indices"] = all_indices() or S["indices"]
                        last["idx"] = time.time()
                    except Exception as e:
                        if "403" in str(e) or "429" in str(e):
                            S["nse_slow_until"] = time.time() + 30
                        log(f"NSE indices: {e}")
                if time.time() >= S["nse_slow_until"] and time.time() - last["watch"] >= (4 if live else 300):
                    try:
                        S["stocks"] = watch("NIFTY 500") or S["stocks"]
                        last["watch"] = time.time()
                    except Exception as e:
                        if "403" in str(e) or "429" in str(e):
                            S["nse_slow_until"] = time.time() + 30
                        log(f"NSE watch: {e}")
            if time.time() - last["members"] >= 3600:
                mem = {}
                for sec in U.SECTORS:
                    try:
                        mem[sec["index"]] = watch(sec["index"])
                    except Exception:
                        pass
                    time.sleep(0.3)
                S["members"] = mem or S["members"]
                last["members"] = time.time()
        except Exception as e:
            log(f"NSE live worker: {e}")
        elapsed = time.monotonic() - t0
        time.sleep(max(0.5, 4.0 - elapsed) if M.is_open() else 30)


def run(log=print):
    last = {"fast": 0, "day": None}
    threading.Thread(target=_nse_worker, kwargs={"log": log}, daemon=True).start()
    while True:
        t0 = time.monotonic()
        try:
            today = M.now_ist().date()
            if last["day"] != today:
                p = DAYS / f"{today}.json"
                S["day"] = json.loads(p.read_text()) if p.exists() else {"snaps": []}
                last["day"] = today
            live = M.is_open()
            if not WS.is_connected() and time.time() > S["slow_until"] and (live or time.time() - last["fast"] > 300):
                ys = list(dict.fromkeys(U.YAHOO.values()))
                if time.time() < S["focus_until"]:
                    ys += [s + ".NS" for s in S["focus"]]
                got = spark(ys)
                with LOCK:
                    for k, v in got.items():
                        cur_t = float((S["spark"].get(k) or {}).get("time") or 0)
                        if float(v.get("time") or 0) >= cur_t:
                            S["spark"][k] = v
                last["fast"] = time.time()
            record()
            S["time"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        except Exception as e:
            log(f"live: {e}")
        elapsed = time.monotonic() - t0
        time.sleep(max(0.2, 2.0 - elapsed) if M.is_open() else 30)
