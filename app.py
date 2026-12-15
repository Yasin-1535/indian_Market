"""Market dashboard: Smart Money (every F&O stock and the three indices, live) on top and the
Sector Map (sectors, the stocks inside, one stock up close) below, on one page.
Run ./run.sh, then open http://localhost:8810.

Two data engines run side by side: sm/ (the Smart Money tape) and sx/ (the Sector Map)."""
import concurrent.futures
import json
import mimetypes
import os
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import numpy as np
import pandas as pd

from sm import feed as F
from sm import replay as RP
from sm import smartapi_ws as WS
from sx import live as L
from sx import market as M
from sx import news as N
from sx import smc
from sx import universe as U
from lab import live as LV
from lab import alerts_scheduler as AL
from lab import broker_exec as BX
from lab import journal as J
from lab import swing_live as SW
from lab import research as RS
from lab import storage as ST
from lab.strategies import STRATEGIES
from lab import angel as AN

BASE_DIR = Path(__file__).resolve().parent
ROOT = BASE_DIR
WEB_DIR = (BASE_DIR / "web").resolve()
PORT = int(os.environ.get("MARKETLAB_PORT", "8810"))
_C = {}
_SL_LOCK = threading.Lock()
_SL_TS = {"base": 0.0, "sm": 0.0, "sx": 0.0, "sw": 0.0}
_REV_YAHOO = {v: k for k, v in U.YAHOO.items()}


def _serverless_warm(path):
    """Lazy per-request cache warm-up when running without background daemons on Vercel."""
    if not os.environ.get("VERCEL"):
        return
    if not _SL_TS["base"]:
        with _SL_LOCK:
            if not _SL_TS["base"]:
                ST.init_db()
                if not U.U["cls"] and U.CLS.exists():
                    try:
                        U.U["cls"] = json.loads(U.CLS.read_text())
                    except Exception:
                        pass
                if not U.U["list"]:
                    if U.U["cls"]:
                        U.U["list"] = {
                            s: {"name": c.get("name") or s, "industry": c.get("industry") or ""}
                            for s, c in U.U["cls"].items()
                        }
                    else:
                        try:
                            U.U["list"] = U.nifty500()
                        except Exception:
                            U.U["list"] = {}
                _SL_TS["base"] = time.time()

    if (path.startswith("/api/sm/") or path == "/api/journal/trades") and (
        not F.STATE["stocks"] or time.time() - _SL_TS["sm"] >= 25
    ):
        with _SL_LOCK:
            if not F.STATE["stocks"] or time.time() - _SL_TS["sm"] >= 25:
                if not F.STATE["industry"]:
                    F.STATE["industry"] = {
                        s: (c.get("industry") or c.get("sector") or "")
                        for s, c in (U.U["cls"] or {}).items()
                    }
                if not F.STATE["meta"]:
                    if U.U["cls"]:
                        ranked = sorted((U.U["cls"] or {}).items(), key=lambda kv: -(kv[1].get("mcap") or 0))[:120]
                        F.STATE["meta"] = {
                            s: {"name": (c.get("name") or s).title(), "ltp": c.get("ltp"), "prev": c.get("ltp"), "value_cr": 0, "ffmc": c.get("mcap") or 0}
                            for s, c in ranked
                        }
                    else:
                        try:
                            F.STATE["meta"] = F.fno_list()
                        except Exception:
                            F.STATE["meta"] = {}
                syms = list(F.STATE["meta"])
                ysyms = list(F.INDICES.values()) + [s + ".NS" for s in syms]
                batches = [ysyms[i:i + 20] for i in range(0, len(ysyms), 20)]
                with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
                    spark_futs = [ex.submit(lambda b: F.spark(b), b) for b in batches]
                    daily_futs = (
                        [ex.submit(lambda kv: (kv[0], F.daily_bars(kv[1])), kv) for kv in F.INDICES.items()]
                        if not F.STATE["daily_idx"]
                        else []
                    )
                    for fut in concurrent.futures.as_completed(spark_futs, timeout=15):
                        try:
                            batch = fut.result()
                        except Exception:
                            batch = {}
                        with F.GOT_LOCK:
                            F.GOT.update(batch)
                    for fut in daily_futs:
                        try:
                            k, df = fut.result(timeout=5)
                            if df is not None:
                                F.STATE["daily_idx"][k] = df
                        except Exception:
                            pass
                try:
                    F.cycle(True, True, fetch_stocks=False, fetch_indices=False)
                except Exception:
                    pass
                _SL_TS["sm"] = time.time()

    if path in ("/api/status", "/api/horizon", "/api/sector", "/api/stock", "/api/tick", "/api/search") and (
        not L.S["indices"] or time.time() - _SL_TS["sx"] >= 25
    ):
        with _SL_LOCK:
            if not L.S["indices"] or time.time() - _SL_TS["sx"] >= 25:
                try:
                    got = L.spark(list(dict.fromkeys(U.YAHOO.values())))
                    with L.LOCK:
                        L.S["spark"].update(got)
                    if got:
                        fb = {}
                        for y, vals in got.items():
                            name = _REV_YAHOO.get(y)
                            if name and vals.get("ltp") and vals.get("prev"):
                                fb[name] = {
                                    "name": name,
                                    "last": round(float(vals["ltp"]), 2),
                                    "pct": round((vals["ltp"] / vals["prev"] - 1) * 100, 2),
                                    "ts": vals.get("time") or time.time(),
                                }
                        if fb:
                            L.S["indices"] = fb
                except Exception:
                    pass
                if not L.S["stocks"] and F.STATE.get("stocks"):
                    L.S["stocks"] = {
                        r["sym"]: {"sym": r["sym"], "ltp": r["ltp"], "pct": r["pct"], "ffmc": r.get("ffmc", 0), "ts": r.get("ts") or time.time()}
                        for r in F.STATE["stocks"].values()
                    }
                L.S["time"] = M.now_ist().isoformat(timespec="seconds")
                _SL_TS["sx"] = time.time()

    if path in ("/api/lab/swing", "/api/alerts/test", "/api/cron/alerts") and (
        SW.STATE["live"] is None or time.time() - _SL_TS["sw"] >= 300
    ):
        with _SL_LOCK:
            if SW.STATE["live"] is None or time.time() - _SL_TS["sw"] >= 300:
                if len(list((SW.B.ROOT / "1d").glob("*.pkl"))) >= 50:
                    try:
                        SW.scan()
                        _SL_TS["sw"] = time.time()
                        return
                    except Exception:
                        pass
                nifty_val, nifty_200, up = 0.0, 0.0, True
                try:
                    nd = U.yahoo_daily("^NSEI", "1y")
                    if nd is not None and len(nd) >= 200:
                        nifty_val = round(float(nd["close"].iloc[-1]), 1)
                        nifty_200 = round(float(nd["close"].rolling(200).mean().iloc[-1]), 1)
                        up = bool(nifty_val > nifty_200)
                except Exception:
                    pass
                SW.STATE["live"] = {
                    "time": int(time.time()),
                    "nifty": nifty_val,
                    "nifty_200": nifty_200,
                    "mkt_up": up,
                    "signals": [],
                    "open": [],
                    "forming": [],
                    "recent": [],
                }
                _SL_TS["sw"] = time.time()


def cached(key, secs, fn):
    if key in _C and time.time() - _C[key][0] < secs:
        return _C[key][1]
    v = fn()
    _C[key] = (time.time(), v)
    return v


def r2(x):
    return None if x is None or (isinstance(x, float) and np.isnan(x)) else round(float(x), 2)


# ---------- sectors ----------

def sec_members(sec):
    return U.members(sec, list((L.S["members"].get(sec["index"]) or {}).keys()))


def series_for(sec):
    """3-4 months of the sector: its NSE index from Yahoo when Yahoo has it, else the median of its stocks."""
    h = U.U["hist"].get("IDX:" + sec["index"])
    if h is not None and len(h) > 70:
        return h["close"].iloc[-70:] / h["close"].iloc[-70] * 100
    return U.sector_series(sec_members(sec))


def all_series():
    return cached(("series", M.now_ist().date().isoformat(), len(U.U["hist"])), 3600,
                  lambda: {s["name"]: series_for(s) for s in U.SECTORS})


def nifty_hist():
    h = U.U["hist"].get("IDX:NIFTY 50")
    return h["close"] if h is not None else None


def ret(series, n):
    if series is None or len(series) <= n:
        return None
    return float(series.iloc[-1] / series.iloc[-1 - n] - 1) * 100


def sector_move(sec, rng):
    ix = L.index_value(sec["index"])
    if rng == "today":
        return ix.get("pct")
    if rng in ("w1", "m1") and ix.get(rng) is not None:
        return ix.get(rng)
    s = all_series().get(sec["name"])
    return ret(s, {"w1": 5, "m1": 21, "m3": 63}[rng])


def nifty_move(rng):
    ix = L.index_value("NIFTY 50")
    if rng == "today":
        return ix.get("pct")
    if rng in ("w1", "m1") and ix.get(rng) is not None:
        return ix[rng]
    return ret(nifty_hist(), {"w1": 5, "m1": 21, "m3": 63}[rng])


def ranks_now(rng):
    v = {s["name"]: sector_move(s, rng) for s in U.SECTORS}
    order = sorted([k for k in v if v[k] is not None], key=lambda k: -v[k])
    return {k: i + 1 for i, k in enumerate(order)}, v


def rank_history(name, weeks=10):
    """Where the sector ranked among the 20 by its trailing month, at the end of each of the last weeks."""
    ser = all_series()
    out = []
    for w in range(weeks, -1, -1):
        end = -1 - w * 5
        vals = {}
        for k, s in ser.items():
            if s is not None and len(s) > 22 - end:
                vals[k] = float(s.iloc[end] / s.iloc[end - 21] - 1)
        order = sorted(vals, key=lambda k: -vals[k])
        if name in order:
            out.append({"date": str(ser[name].index[end].date()), "rank": order.index(name) + 1})
    return out


def themes():
    """Basic industries across the Nifty 500 with at least 5 stocks: their middle stock today and how many beat Nifty."""
    nifty = (L.index_value("NIFTY 50") or {}).get("pct") or 0
    by = {}
    for s, c in U.U["cls"].items():
        p = L.price(s)
        if c.get("basic") and p.get("pct") is not None:
            by.setdefault(c["basic"], []).append((s, p["pct"], c.get("sector")))
    out = []
    for b, rows in by.items():
        if len(rows) < 5:
            continue
        mid = float(np.median([r[1] for r in rows]))
        out.append({"name": b, "parent": rows[0][2], "n": len(rows), "beat": sum(r[1] > nifty for r in rows), "pct": round(mid, 2)})
    return sorted([t for t in out if t["pct"] > nifty], key=lambda t: -t["pct"])[:8]


def since(sec_name, iso):
    """How far the sector moved from the day of a headline to now."""
    s = all_series().get(sec_name)
    if s is None:
        return None
    d = pd.Timestamp(iso).tz_convert(M.IST).tz_localize(None).normalize()
    before = s[s.index < d]
    if not len(before):
        return None
    today = L.index_value(next(x["index"] for x in U.SECTORS if x["name"] == sec_name)).get("pct") or 0
    return round((float(s.iloc[-1] / before.iloc[-1]) * (1 + today / 100) - 1) * 100, 2)


def pins(items, dates):
    """Headlines bucketed onto the chart's days: per day a stack of N / R / P."""
    out = {}
    ds = [pd.Timestamp(d) for d in dates]
    for h in items:
        t = pd.Timestamp(h["time"]).tz_convert(M.IST).tz_localize(None).normalize()
        cand = [d for d in ds if d <= t]
        if not cand:
            continue
        k = str(cand[-1].date())
        out.setdefault(k, []).append({"tag": h["tag"][0], "title": h["title"], "source": h["source"], "link": h["link"]})
    return out


def rel_chart(a, b, items):
    """Two series rebased to 100 over the same days, with headline pins."""
    if a is None or b is None:
        return None
    df = pd.concat([a, b], axis=1).ffill().dropna().iloc[-55:]
    if len(df) < 5:
        return None
    df = df / df.iloc[0] * 100
    dates = [str(d.date()) for d in df.index]
    return {"dates": dates, "a": [r2(x) for x in df.iloc[:, 0]], "b": [r2(x) for x in df.iloc[:, 1]], "pins": pins(items, dates)}


def horizon(rng):
    rk, vals = ranks_now(rng)
    first = L.S["day"]["snaps"][0]["sec"] if L.S["day"]["snaps"] else {}
    rk_open = {k: i + 1 for i, k in enumerate(sorted(first, key=lambda k: -first[k]))} if first else {}
    snaps = L.S["day"]["snaps"]
    secs = []
    for sec in U.SECTORS:
        mem = sec_members(sec)
        size = sum((L.S["stocks"].get(s) or {}).get("ffmc", 0) for s in mem)
        ix = L.index_value(sec["index"])
        v = vals.get(sec["name"])
        trail = None
        if rng == "today" and len(snaps) > 6:
            trail = snaps[-7]["sec"].get(sec["name"])
        secs.append({"name": sec["name"], "index": sec["index"], "group": sec["group"], "v": r2(v), "size": size, "n": len(mem),
                     "rank": rk.get(sec["name"]), "rank_open": rk_open.get(sec["name"]), "trail": r2(trail), "live": bool(ix.get("live")),
                     "path": [[s["m"], s["sec"].get(sec["name"])] for s in snaps] if rng == "today" else []})
    climb = [{"name": s["name"], "from": s["rank_open"], "to": s["rank"]} for s in secs if s["rank_open"] and s["rank"]]
    if rng != "today":
        prev = {}
        for sec in U.SECTORS:
            sr = all_series().get(sec["name"])
            n = {"w1": 5, "m1": 21, "m3": 63}[rng]
            if sr is not None and len(sr) > n + 6:
                prev[sec["name"]] = float(sr.iloc[-6] / sr.iloc[-6 - n] - 1)
        order = sorted(prev, key=lambda k: -prev[k])
        climb = [{"name": k, "from": order.index(k) + 1, "to": rk[k]} for k in order if k in rk]
    news = []
    for sec in U.SECTORS:
        for h in N.sector(sec["name"], wait=False)[:4]:
            news.append({**h, "sector": sec["name"]})
    news.sort(key=lambda h: h["time"], reverse=True)
    for h in news[:14]:
        h["since"] = since(h["sector"], h["time"])
    mk = _C.get("mk", (0, []))[1]
    n = nifty_hist()
    chart = None
    if n is not None:
        c = n.iloc[-60:]
        dates = [str(d.date()) for d in c.index]
        chart = {"dates": dates, "a": [r2(x) for x in c], "pins": pins(mk + news, dates)}
    return {"range": rng, "nifty": {"v": r2(nifty_move(rng)), "last": L.index_value("NIFTY 50").get("last")}, "sectors": secs, "groups": U.GROUPS,
            "climb": climb, "themes": themes() if rng == "today" else [], "news": news[:14], "chart": chart,
            "snaps": [{"m": s["m"], "nifty": s["nifty"]} for s in snaps]}


def stock_row(s, c=None):
    c = c or U.U["cls"].get(s, {})
    p = L.price(s)
    st = U.stats(s)
    ltp = p.get("ltp")
    vr = (p.get("volume") or 0) / st["vol60"] if st.get("vol60") else None
    return {"sym": s, "name": (c.get("name") or p.get("name") or s), "group": c.get("industry") or "Other", "basic": c.get("basic"),
            "ltp": r2(ltp), "pct": r2(p.get("pct")), "mcap": c.get("mcap") or p.get("ffmc") or 0, "live": bool(p.get("live")),
            "w1": r2(st.get("w1")), "m1": r2(st.get("m1")), "m3": r2(st.get("m3")),
            "above50": (ltp > st["dma50"]) if ltp and st.get("dma50") else None, "near_high": bool(ltp and st.get("high52") and ltp >= st["high52"] * .95),
            "vol_ratio": r2(vr), "high52": r2(c.get("high52") or st.get("high52")), "dma50": r2(st.get("dma50"))}


def sector_view(name, rng):
    sec = next((x for x in U.SECTORS if x["name"].lower() == name.lower()), None)
    if not sec:
        return {"error": "unknown sector"}
    mem = sec_members(sec)
    L.focus(mem)
    rows = [stock_row(s) for s in mem]
    rows = [r for r in rows if r["ltp"]]
    groups = {}
    for r in rows:
        groups.setdefault(r["group"], []).append(r)
    glist = [{"name": g, "n": len(v), "mid": r2(np.median([r["pct"] for r in v if r["pct"] is not None])), "above50": sum(r["above50"] for r in v),
              "stocks": sorted(v, key=lambda r: -(r["mcap"] or 0))} for g, v in groups.items()]
    glist.sort(key=lambda g: -sum(r["mcap"] or 0 for r in g["stocks"]))
    if len(glist) > 6:     # small groups fold into one
        rest = [r for g in glist[5:] for r in g["stocks"]]
        glist = glist[:5] + [{"name": "Other index members", "n": len(rest), "mid": r2(np.median([r["pct"] for r in rest])),
                              "above50": sum(r["above50"] for r in rest), "stocks": rest}]
    ix = L.index_value(sec["index"])
    rk, vals = ranks_now("today")
    snaps = L.S["day"]["snaps"]
    first = snaps[0]["sec"] if snaps else {}
    rk_open = sorted(first, key=lambda k: -first[k]).index(sec["name"]) + 1 if sec["name"] in first else None
    # stocks the sector index holds that NSE's classification files under another sector
    ix_mem = set((L.S["members"].get(sec["index"]) or {}).keys())
    own = set(U.members(sec))
    others = []
    for s in sorted(ix_mem - own):
        o = next((x for x in U.SECTORS if x is not sec and s in U.members(x)), None)
        if o:
            p = L.price(s)
            others.append({"sym": s, "sector": o["name"], "ltp": r2(p.get("ltp")), "pct": r2(p.get("pct"))})
    ser = all_series().get(sec["name"])
    wk_above = 0
    for r in rows:
        h = U.U["hist"].get(r["sym"])
        if h is not None and len(h) > 56:
            wk_above += int(h["close"].iloc[-6] > h["close"].iloc[-56:-6].mean())
    news = N.sector(sec["name"])
    for h in news:
        h["since"] = since(sec["name"], h["time"])
    mid = r2(np.median([r["pct"] for r in rows if r["pct"] is not None])) if rows else None
    nifty_pe = (L.S["indices"].get("NIFTY 50") or {}).get("pe")
    return {"name": sec["name"], "index": sec["index"], "group": sec["group"],
            "ix": {"last": ix.get("last"), "pct": ix.get("pct"), "w1": r2(sector_move(sec, "w1")), "m1": r2(sector_move(sec, "m1")),
                   "m3": r2(sector_move(sec, "m3")), "pe": ix.get("pe"), "live": bool(ix.get("live"))},
            "nifty": {"pct": r2(nifty_move("today")), "w1": r2(nifty_move("w1")), "m1": r2(nifty_move("m1")), "m3": r2(nifty_move("m3")), "pe": nifty_pe},
            "rank": rk.get(sec["name"]), "rank_open": rk_open, "n": len(rows), "middle": mid, "groups": glist, "others": others[:14],
            "rank_hist": rank_history(sec["name"]),
            "inside": {"above50": sum(r["above50"] for r in rows), "above50_wk": wk_above, "rose_week": sum((r["w1"] or 0) > 0 for r in rows),
                       "near_high": sum(r["near_high"] for r in rows), "busy": sum((r["vol_ratio"] or 0) > 1.5 for r in rows), "n": len(rows)},
            "movers": sorted([r for r in rows if r["w1"] is not None], key=lambda r: -r["w1"])[:6],
            "laggards": sorted([r for r in rows if r["w1"] is not None], key=lambda r: r["w1"])[:4],
            "news": news[:10], "chart": rel_chart(ser, nifty_hist(), news)}


def stock_view(sym):
    sym = sym.upper()
    c = U.U["cls"].get(sym) or {}
    try:
        q = cached(("q", sym), 30, lambda: U.quote(sym))
    except Exception:
        q = {}
    c = {**c, **{k: v for k, v in q.items() if v is not None and k in ("delivery", "volume", "pe", "high52", "low52", "mcap", "name", "basic", "industry", "sector")}}
    row = stock_row(sym, c)
    sec = next((x for x in U.SECTORS if sym in sec_members(x)), None)
    peers = []
    if sec:
        peers = [stock_row(s) for s in sec_members(sec)]
        peers = [p for p in peers if p["group"] == row["group"] and p["ltp"]]
    L.focus([sym] + [p["sym"] for p in peers])
    st = U.stats(sym)
    h = U.U["hist"].get(sym)
    sser = all_series().get(sec["name"]) if sec else None
    against = []
    if sec:
        sx = L.index_value(sec["index"])
        for k, lab in (("today", "Today"), ("w1", "Week"), ("m1", "1 month"), ("m3", "3 months")):
            a = row["pct"] if k == "today" else row[k]
            b = sx.get("pct") if k == "today" else sector_move(sec, k)
            against.append({"label": lab, "stock": r2(a), "sector": r2(b), "gap": r2(a - b) if a is not None and b is not None else None})
    rank = None
    if sec and row["w1"] is not None:
        ws = sorted([p for p in (stock_row(s) for s in sec_members(sec)) if p["w1"] is not None], key=lambda p: -p["w1"])
        rank = {"pos": next((i + 1 for i, p in enumerate(ws) if p["sym"] == sym), None), "of": len(ws)}
    lines = None
    if h is not None and len(h) > 63:
        a = h["close"].iloc[-63:]
        lines = {"stock": [r2(x / a.iloc[0] * 100) for x in a]}
        n = nifty_hist()
        if n is not None:
            nn = n.reindex(a.index).ffill()
            lines["nifty"] = [r2(x / nn.iloc[0] * 100) for x in nn]
        if sser is not None:
            ss = sser.reindex(a.index).ffill().bfill()
            lines["sector"] = [r2(x / ss.iloc[0] * 100) for x in ss]
        lines["m3"] = {"stock": r2(ret(h["close"], 63)), "sector": r2(sector_move(sec, "m3")) if sec else None, "nifty": r2(nifty_move("m3"))}
    news = N.stock(sym, c.get("name"))
    vol60 = st.get("vol60")
    return {"sym": sym, "row": row, "cls": {k: c.get(k) for k in ("sector", "industry", "basic", "pe", "mcap", "delivery", "high52", "low52", "name")},
            "sector": sec and {"name": sec["name"], "index": sec["index"]}, "peers": sorted(peers, key=lambda p: -(p["pct"] or -99)),
            "against": against, "rank": rank, "lines": lines, "news": news,
            "volume": {"today": q.get("volume"), "normal": r2(vol60), "ratio": r2((q.get("volume") or 0) / vol60) if vol60 else None},
            "delivery": c.get("delivery"), "dma50": r2(st.get("dma50")),
            "chart": rel_chart(h["close"] if h is not None else None, nifty_hist(), news)}


def search(q):
    q = q.strip().upper()
    out = [{"type": "sector", "name": s["name"]} for s in U.SECTORS if q in s["name"].upper()]
    for s, c in U.U["cls"].items():
        if q in s or q in (c.get("name") or "").upper():
            out.append({"type": "stock", "sym": s, "name": c.get("name"), "pct": L.price(s).get("pct")})
        if len(out) > 14:
            break
    return out


def chart(sym, tf):
    rng = {"1m": "5d", "5m": "1mo", "15m": "60d", "60m": "2y", "1d": "5y"}[tf]
    y = sym if sym.startswith("^") else sym + ".NS"
    d = M.get_json(f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(y)}?interval={tf}&range={rng}")["chart"]["result"][0]
    o = d["indicators"]["quote"][0]
    df = pd.DataFrame({k: o[k] for k in ("open", "high", "low", "close", "volume")},
                      index=pd.to_datetime(d["timestamp"], unit="s", utc=True)).dropna(subset=["open", "high", "low", "close"])
    df["volume"] = df["volume"].fillna(0)
    rd = smc.read(df, 2 if tf in ("1m", "5m") else 3) if len(df) >= 30 else None
    m = d["meta"]
    return {"sym": sym, "tf": tf, "ltp": m.get("regularMarketPrice"), "prev": m.get("chartPreviousClose"), "time": m.get("regularMarketTime"),
            "candles": [{"time": int(t.timestamp()), "open": r.open, "high": r.high, "low": r.low, "close": r.close, "volume": r.volume} for t, r in df.iterrows()],
            "read": rd}


def tick(syms):
    """Live prices for the symbols on screen (the page polls this every 3 seconds)."""
    out = {s: {"ltp": r2(L.price(s).get("ltp")), "pct": r2(L.price(s).get("pct"))} for s in syms}
    ix = {s["name"]: {"v": r2(L.index_value(s["index"]).get("pct")), "last": L.index_value(s["index"]).get("last")} for s in U.SECTORS}
    n = L.index_value("NIFTY 50")
    return {"stocks": out, "sectors": ix, "nifty": {"v": r2(n.get("pct")), "last": n.get("last")}, "time": L.S["time"], "market": M.market_status()}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _parse_request(self):
        """Resolve effective path and query dict across local HTTPServer and Vercel rewrites."""
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        path = u.path or "/"
        if "__vpath" in q:
            path = "/" + q.pop("__vpath").lstrip("/")
        elif path in ("/app.py", "/api/index.py", "/api/index", "/api/app.py"):
            recovered = None
            for hdr in ("x-vercel-original-url", "x-forwarded-uri", "x-matched-path"):
                val = (self.headers.get(hdr) or "").strip()
                if val:
                    cand = urlparse(val).path
                    if cand and cand not in ("/app.py", "/api/index.py", "/api/index", "/api/app.py"):
                        recovered = cand
                        break
            if not recovered:
                matches = parse_qs(self.headers.get("x-now-route-matches") or "")
                if "1" in matches:
                    recovered = "/" + matches["1"][0].lstrip("/")
            path = recovered or "/"
        return path, q

    def _serve_web(self, req_path):
        """Serve static frontend files relative to BASE_DIR / 'web' without relying on cwd."""
        rel = "index.html" if req_path == "/" else req_path.lstrip("/")
        if rel == "web" or rel == "web/":
            rel = "index.html"
        elif rel.startswith("web/"):
            rel = rel[4:]
        target = (WEB_DIR / rel).resolve()
        if req_path == "/" and not target.is_file():
            target = (WEB_DIR / "smart.html").resolve()
        try:
            target.relative_to(WEB_DIR)
        except ValueError:
            return False
        if not target.is_file():
            return False
        body = target.read_bytes()
        ctype, _ = mimetypes.guess_type(str(target))
        if not ctype:
            ctype = "text/html" if target.suffix in (".html", ".htm") else "application/octet-stream"
        if ctype.startswith("text/"):
            ctype = f"{ctype}; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        if target.suffix in (".html", ".htm"):
            self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        return True

    def send_json(self, obj, code=200):
        body = json.dumps(obj, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        if os.environ.get("VERCEL"):
            self.end_headers()
            self.wfile.write(b"retry: 30000\n: serverless\n\n")
            return
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        seq, quiet = -1, 0
        try:
            while True:
                snap = AN.snapshot(seq)
                if snap:
                    seq = max(v.get("seq", 0) for v in snap.values())
                    msg = {k: [v.get("ltp"), v.get("open"), v.get("high"), v.get("low"), v.get("prev"), v.get("vol"), v.get("t")] for k, v in snap.items()}
                    self.wfile.write(b"data: " + json.dumps(msg).encode() + b"\n\n")
                    self.wfile.flush()
                    quiet = 0
                else:
                    if seq >= 0 and not AN.HUB:              # the feed was switched off: start again from scratch
                        seq = -1
                    quiet += 1
                    if quiet % 40 == 0:                       # a heartbeat every ~10 s keeps the connection open
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
                time.sleep(0.25)
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def _local(self):
        """Restrict state-mutating requests to same-origin UI calls (`localhost` locally, matching Host on Vercel)."""
        host = (self.headers.get("Host") or "").split(":")[0].lower()
        origin = self.headers.get("Origin")
        orig_host = (urlparse(origin).hostname or "").lower() if origin else None
        local_hosts = ("localhost", "127.0.0.1")
        if os.environ.get("VERCEL"):
            ok_host = bool(host)
            ok_origin = orig_host is None or orig_host == host
        else:
            ok_host = host in local_hosts
            ok_origin = orig_host is None or orig_host in local_hosts
        return ok_host and ok_origin and self.headers.get("X-Requested-With") == "marketlab"

    def do_POST(self):
        req_path, _ = self._parse_request()
        if not self._local():
            return self.send_json({"error": "forbidden"}, 403)
        _serverless_warm(req_path)
        try:
            n = min(int(self.headers.get("Content-Length") or 0), 10000)
            body = json.loads(self.rfile.read(n) or b"{}") if n else {}
            if req_path == "/api/rt/keys":
                AN.save_keys(body)
                WS.notify_settings_changed()
                return self.send_json({"ok": True, **AN.public_status()})
            if req_path == "/api/rt/mode":
                AN.set_mode(body.get("mode"))
                WS.notify_settings_changed()
                return self.send_json({"ok": True, **AN.public_status()})
            if req_path == "/api/rt/forget":
                AN.forget_keys()
                WS.notify_settings_changed()
                return self.send_json({"ok": True, **AN.public_status()})
            if req_path == "/api/settings/trading":
                return self.send_json({"ok": True, **AN.save_trading_settings(body)})
            if req_path == "/api/alerts/test":
                return self.send_json(AL.send_test_alert(log=lambda m: print(m, flush=True)))
            if req_path == "/api/orders/stage":
                return self.send_json(BX.stage_order(body))
        except ValueError as e:
            return self.send_json({"ok": False, "error": str(e)}, 400)
        except RuntimeError as e:
            return self.send_json({"ok": False, "error": str(e)}, 502)
        except Exception as e:
            return self.send_json({"ok": False, "error": f"Something went wrong: {str(e)[:120]}"}, 500)
        return self.send_json({"error": "not found"}, 404)

    def _read_json_body(self):
        n = min(int(self.headers.get("Content-Length") or 0), 20000)
        return json.loads(self.rfile.read(n) or b"{}") if n else {}

    def _trade_id_from_path(self, path):
        prefix = "/api/journal/trades/"
        if not path.startswith(prefix):
            return None
        tail = path[len(prefix):].strip("/")
        if not tail.isdigit():
            raise ValueError("Invalid trade ID")
        return int(tail)

    def do_PATCH(self):
        req_path, _ = self._parse_request()
        if not self._local():
            return self.send_json({"error": "forbidden"}, 403)
        _serverless_warm(req_path)
        try:
            tid = self._trade_id_from_path(req_path)
            if tid is not None:
                body = self._read_json_body()
                return self.send_json({"ok": True, "trade": J.patch_trade(tid, body)})
        except LookupError as e:
            return self.send_json({"ok": False, "error": str(e)}, 404)
        except ValueError as e:
            return self.send_json({"ok": False, "error": str(e)}, 400)
        except Exception as e:
            return self.send_json({"ok": False, "error": str(e)[:140]}, 500)
        return self.send_json({"error": "not found"}, 404)

    def do_DELETE(self):
        req_path, _ = self._parse_request()
        if not self._local():
            return self.send_json({"error": "forbidden"}, 403)
        _serverless_warm(req_path)
        try:
            tid = self._trade_id_from_path(req_path)
            if tid is not None:
                J.remove_trade(tid)
                return self.send_json({"ok": True, "id": tid})
        except LookupError as e:
            return self.send_json({"ok": False, "error": str(e)}, 404)
        except ValueError as e:
            return self.send_json({"ok": False, "error": str(e)}, 400)
        except Exception as e:
            return self.send_json({"ok": False, "error": str(e)[:140]}, 500)
        return self.send_json({"error": "not found"}, 404)

    def do_GET(self):
        req_path, q = self._parse_request()
        if req_path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return
        if not req_path.startswith("/api/"):
            if self._serve_web(req_path):
                return
            return self.send_json({"error": "not found", "path": req_path}, 404)
        _serverless_warm(req_path)
        try:
            # Smart Money
            if req_path == "/api/sm/live":
                return self.send_json(F.snapshot(paths=q.get("paths", "1") == "1"))
            if req_path == "/api/sm/chart":
                return self.send_json(F.chart(q.get("sym", "NIFTY").upper(), q.get("tf", "5m")))
            if req_path == "/api/sm/quote":
                return self.send_json(F.quote(q.get("sym", "NIFTY").upper()))
            # Smart Money replay: any saved past session, minute by minute
            if req_path == "/api/sm/replay/dates":
                return self.send_json({"dates": RP.dates()})
            if req_path == "/api/sm/replay":
                return self.send_json(RP.frame(q.get("date", ""), int(q.get("m", "375")), step=int(q.get("step", "5"))))
            # Live prices: the chosen source and the real-time stream (Angel One mode)
            if req_path == "/api/rt/status":
                return self.send_json(AN.public_status())
            if req_path == "/api/rt/stream":
                return self.stream()
            # Alerts, position sizing & execution/journal routes
            if req_path == "/api/settings/trading":
                return self.send_json(AN.trading_settings(redact=True))
            if req_path == "/api/alerts/logs":
                return self.send_json({"logs": ST.recent_alert_logs(limit=int(q.get("limit", "25")))})
            if req_path == "/api/cron/alerts":
                secret = os.environ.get("CRON_SECRET", "").strip()
                auth = self.headers.get("Authorization", "")
                if secret and auth != f"Bearer {secret}":
                    return self.send_json({"ok": False, "error": "unauthorized"}, 401)
                scan_type = "EOD_335" if q.get("scan") == "eod" else "PRE_CLOSE_315"
                return self.send_json({"ok": True, **AL.run_scheduled_scan(scan_type)})
            if req_path == "/api/orders/preview":
                entry = float(q.get("entry") or 0)
                if entry <= 0:
                    return self.send_json({"ok": False, "error": "entry must be > 0"}, 400)
                sl = float(q["sl"]) if q.get("sl") else None
                tgt = float(q["target_3r"]) if q.get("target_3r") else None
                return self.send_json({"ok": True, **BX.calculate_sizing(entry, sl, tgt)})
            if req_path == "/api/journal/trades":
                return self.send_json(J.list_journal(status=q.get("status") or None))
            # Research note under the stock chart
            if req_path == "/api/research":
                sym = q.get("sym", "").upper()
                if not sym or sym in AN.INDEX_TOKENS:
                    return self.send_json({"error": "indices have no company report"})
                return self.send_json(RS.report(sym, fresh=q.get("fresh") == "1"))
            # Strategy Lab
            if req_path == "/api/lab/trades":
                sym = q.get("sym", "NIFTY").upper()
                if sym not in LV.B.INDICES:          # stocks: swing system only
                    return self.send_json(SW.trades_for(sym, q.get("strat") or None, q.get("exit") or None))
                if q.get("tf") == "1d":
                    return self.send_json({"trades": [], "note": "Index: the intraday system runs on the 5m chart."})
            if req_path == "/api/lab/swing":
                return self.send_json(SW.summary())
            if req_path == "/api/lab/trades":
                return self.send_json(LV.chart_trades(q.get("sym", "NIFTY").upper(), q.get("tf", "5m"), q.get("strat") or None,
                                                      q.get("trend") or None, q.get("exit") or None))
            if req_path == "/api/lab/summary":
                p = M.DATA / "lab_summary.json"
                return self.send_json({**json.loads(p.read_text()), "list": list(STRATEGIES)} if p.exists() else {"error": "run python -m lab.report"})
            if req_path == "/api/lab/journal":
                return self.send_json(LV.journal())
            # Sector Map
            if req_path == "/api/status":
                return self.send_json({"ready": bool(L.S["indices"]) and bool(U.U["cls"]), "progress": U.U["progress"], "time": L.S["time"],
                                       "classified": len(U.U["cls"]), "history": len(U.U["hist"])})
            if req_path == "/api/horizon":
                return self.send_json(horizon(q.get("range", "today")))
            if req_path == "/api/sector":
                return self.send_json(sector_view(q.get("name", "Energy"), q.get("range", "today")))
            if req_path == "/api/stock":
                return self.send_json(stock_view(q.get("sym", "RELIANCE")))
            if req_path == "/api/search":
                return self.send_json(search(q.get("q", "")))
            if req_path == "/api/chart":
                return self.send_json(chart(q.get("sym", "RELIANCE").upper(), q.get("tf", "5m")))
            if req_path == "/api/tick":
                return self.send_json(tick([s for s in q.get("syms", "").split(",") if s][:150]))
        except Exception as e:
            import traceback
            traceback.print_exc()
            return self.send_json({"error": str(e)}, 500)
        return self.send_json({"error": "not found", "path": req_path}, 404)


handler = Handler


def boot():
    log = lambda m: print(m, flush=True)
    ST.init_db()
    U.U["list"] = U.nifty500()
    if U.CLS.exists():
        U.U["cls"] = json.loads(U.CLS.read_text())
    threading.Thread(target=L.run, kwargs={"log": log}, daemon=True).start()
    threading.Thread(target=F.run, kwargs={"log": log}, daemon=True).start()
    threading.Thread(target=LV.run, kwargs={"log": log}, daemon=True).start()
    threading.Thread(target=SW.run, kwargs={"log": log}, daemon=True).start()
    threading.Thread(target=AL.run, kwargs={"log": log}, daemon=True).start()

    def live_symbols():
        syms = {p.stem for p in (M.DATA / "bars" / "1d").glob("*.pkl")} | set(U.U.get("list") or {}) | set(F.STATE.get("meta") or {})
        return sorted(s for s in syms if s not in AN.INDEX_TOKENS and s != "INDIAVIX" and not s.startswith("NIFTY"))[:990]
    threading.Thread(target=WS.run, args=(live_symbols,), kwargs={"log": log}, daemon=True).start()
    log("live prices: " + ("your Angel One account (real-time)" if AN.enabled() else "free public data (change it with the Live prices button)"))


    def slow():
        while True:
            try:
                U.build_classification(log)
                U.build_history(log)
            except Exception as e:
                log(f"universe: {e}")
            time.sleep(3600)
    threading.Thread(target=slow, daemon=True).start()

    def warm():
        while True:
            try:
                N.warm([s["name"] for s in U.SECTORS])
                _C["mk"] = (time.time(), N.market())
            except Exception as e:
                log(f"news: {e}")
            time.sleep(600)
    threading.Thread(target=warm, daemon=True).start()


if __name__ == "__main__":
    boot()
    print(f"Market LAB: http://localhost:{PORT}", flush=True)
    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, request, client_address):
            import sys
            if isinstance(sys.exc_info()[1], (ConnectionError, TimeoutError)):
                return                      # a browser tab closed or reloaded: nothing to report
            super().handle_error(request, client_address)
    Server(("127.0.0.1", PORT), Handler).serve_forever()
