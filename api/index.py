"""Vercel Serverless Function entrypoint wrapping Market Lab's HTTP Handler.

On Vercel (`VERCEL=1`), long-lived daemon threads and SSE infinite loops are bypassed:
  - Writable state (SQLite WAL DB, settings.json, daily caches) lives under `/tmp/marketlab_data`
    (pre-seeded from `seed/*.json`).
  - Smart Money, Sector Map, and Swing Lab caches warm lazily on cold start using concurrent
    Yahoo spark batches (`~1-3s`) and stay cached in module memory per warm container.
  - `/api/rt/stream` returns a fast closed SSE frame rather than holding a Lambda open.
"""
import concurrent.futures
import json
import os
import sys
import threading
import time
from pathlib import Path
from urllib.parse import parse_qs, urlparse

os.environ.setdefault("VERCEL", "1")

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app as APP  # noqa: E402
from lab import alerts_scheduler as AL  # noqa: E402
from lab import bars as B  # noqa: E402
from lab import storage as ST  # noqa: E402
from lab import swing_live as SW  # noqa: E402
from sm import feed as F  # noqa: E402
from sm import market as M  # noqa: E402
from sx import live as SX_L  # noqa: E402
from sx import universe as U  # noqa: E402

_WARM_LOCK = threading.Lock()
_WARM_TS = {"base": 0.0, "sm": 0.0, "sx": 0.0, "sw": 0.0}
_REV_YAHOO = {v: k for k, v in U.YAHOO.items()}


def _ensure_base():
    if _WARM_TS["base"]:
        return
    with _WARM_LOCK:
        if _WARM_TS["base"]:
            return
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
        _WARM_TS["base"] = time.time()


def _warm_sm():
    if F.STATE["stocks"] and time.time() - _WARM_TS["sm"] < 25:
        return
    with _WARM_LOCK:
        if F.STATE["stocks"] and time.time() - _WARM_TS["sm"] < 25:
            return
        if not F.STATE["industry"]:
            F.STATE["industry"] = {
                s: (c.get("industry") or c.get("sector") or "")
                for s, c in (U.U["cls"] or {}).items()
            }
        if not F.STATE["meta"]:
            if U.U["cls"]:
                ranked = sorted(
                    U.U["cls"].items(),
                    key=lambda kv: -(kv[1].get("mcap") or 0),
                )[:120]
                F.STATE["meta"] = {
                    s: {
                        "name": (c.get("name") or s).title(),
                        "ltp": c.get("ltp"),
                        "prev": c.get("ltp"),
                        "value_cr": 0,
                        "ffmc": c.get("mcap") or 0,
                    }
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

        def _fetch_idx_daily(k_y):
            k, y = k_y
            try:
                return k, F.daily_bars(y)
            except Exception:
                return k, None

        def _fetch_batch(b):
            try:
                return F.spark(b)
            except Exception:
                return {}

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            spark_futs = [ex.submit(_fetch_batch, b) for b in batches]
            daily_futs = (
                [ex.submit(_fetch_idx_daily, kv) for kv in F.INDICES.items()]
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
        _WARM_TS["sm"] = time.time()


def _warm_sx():
    if SX_L.S["indices"] and time.time() - _WARM_TS["sx"] < 25:
        return
    with _WARM_LOCK:
        if SX_L.S["indices"] and time.time() - _WARM_TS["sx"] < 25:
            return
        try:
            got = SX_L.spark(list(dict.fromkeys(U.YAHOO.values())))
            with SX_L.LOCK:
                SX_L.S["spark"].update(got)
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
                    SX_L.S["indices"] = fb
        except Exception:
            pass
        if not SX_L.S["stocks"] and F.STATE.get("stocks"):
            SX_L.S["stocks"] = {
                r["sym"]: {
                    "sym": r["sym"],
                    "ltp": r["ltp"],
                    "pct": r["pct"],
                    "ffmc": r.get("ffmc", 0),
                    "ts": r.get("ts") or time.time(),
                }
                for r in F.STATE["stocks"].values()
            }
        SX_L.S["time"] = M.now_ist().isoformat(timespec="seconds")
        _WARM_TS["sx"] = time.time()


def _warm_swing():
    if SW.STATE["live"] is not None and time.time() - _WARM_TS["sw"] < 300:
        return
    with _WARM_LOCK:
        if SW.STATE["live"] is not None and time.time() - _WARM_TS["sw"] < 300:
            return
        has_local_bars = len(list((B.ROOT / "1d").glob("*.pkl"))) >= 50
        if has_local_bars:
            try:
                SW.scan()
                _WARM_TS["sw"] = time.time()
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
        _WARM_TS["sw"] = time.time()


def _warm_for_path(path):
    _ensure_base()
    if path.startswith("/api/sm/") or path == "/api/journal/trades":
        _warm_sm()
    if path in ("/api/status", "/api/horizon", "/api/sector", "/api/stock", "/api/tick", "/api/search"):
        _warm_sx()
    if path in ("/api/lab/swing", "/api/alerts/test", "/api/cron/alerts"):
        _warm_swing()


class handler(APP.Handler):
    """Vercel Serverless HTTP handler inheriting Market Lab's full route suite."""

    def do_GET(self):
        if not hasattr(self, "directory"):
            self.directory = str(ROOT / "web")
        u = urlparse(self.path)
        if u.path == "/api/rt/stream":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(b"retry: 30000\n: serverless\n\n")
            return
        if u.path == "/api/cron/alerts":
            secret = os.environ.get("CRON_SECRET", "").strip()
            auth = self.headers.get("Authorization", "")
            if secret and auth != f"Bearer {secret}":
                return self.send_json({"ok": False, "error": "unauthorized"}, 401)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            scan_type = "EOD_335" if q.get("scan") == "eod" else "PRE_CLOSE_315"
            _warm_for_path(u.path)
            return self.send_json({"ok": True, **AL.run_scheduled_scan(scan_type)})
        _warm_for_path(u.path)
        return super().do_GET()

    def do_POST(self):
        if not hasattr(self, "directory"):
            self.directory = str(ROOT / "web")
        _warm_for_path(urlparse(self.path).path)
        return super().do_POST()

    def do_PATCH(self):
        if not hasattr(self, "directory"):
            self.directory = str(ROOT / "web")
        _warm_for_path(urlparse(self.path).path)
        return super().do_PATCH()

    def do_DELETE(self):
        if not hasattr(self, "directory"):
            self.directory = str(ROOT / "web")
        _warm_for_path(urlparse(self.path).path)
        return super().do_DELETE()
