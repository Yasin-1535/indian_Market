"""Persistent Angel One SmartAPI WebSocket v2 engine (SmartWebSocketV2).

Reads credentials from `data/settings.json`, handles daily TOTP session refresh,
paced subscription rate-limit queuing, exponential-backoff auto-reconnection,
in-memory live tick & 1m candle aggregation, and 1-second batch SQLite WAL writes
via `lab/storage.py`.
"""
import collections
import json
import struct
import threading
import time
import urllib.request

try:
    import websocket
except ImportError:
    websocket = None

from lab import angel as AN
from lab import storage as ST
from . import market as M

LIVE_TICKS = {}          # symbol -> {symbol, token, ltp, open, high, low, prev, volume, oi, ts, seq}
LIVE_CANDLES_1M = {}     # symbol -> {minute_ts: {open, high, low, close, volume, oi}}
_CACHE_LOCK = threading.Lock()

_TICK_QUEUE = collections.deque(maxlen=50000)
_CANDLE_DIRTY = {}       # (symbol, minute_ts) -> dict
_QUEUE_LOCK = threading.Lock()

_STATE = {
    "connected": False,
    "state": "free",
    "error": None,
    "subscribed": 0,
    "ticks": 0,
    "since": None,
    "last_db_flush": None,
    "db_rows_written": 0,
}
_WAKE = threading.Event()
_CUR_CLIENT = {"ws": None}


def is_connected():
    """True only when SmartWebSocketV2 is actively connected and receiving/holding live session ticks."""
    return bool(_STATE["connected"] and AN.enabled() and LIVE_TICKS)


def get_tick(sym):
    with _CACHE_LOCK:
        row = LIVE_TICKS.get(sym)
        return dict(row) if row else None


def snapshot(since=-1):
    with _CACHE_LOCK:
        if since < 0:
            return {s: dict(v) for s, v in LIVE_TICKS.items()}
        return {s: dict(v) for s, v in LIVE_TICKS.items() if v.get("seq", 0) > since}


def minute_closes(sym):
    with _CACHE_LOCK:
        c = LIVE_CANDLES_1M.get(sym) or {}
        return {m: bar["close"] for m, bar in c.items()}


def status():
    return dict(_STATE)


def notify_settings_changed():
    """Wake the background WebSocket manager immediately when settings.json or mode changes."""
    _STATE["connected"] = False
    cur = _CUR_CLIENT.get("ws")
    if cur is not None:
        cur.close()
    _WAKE.set()


class SmartWebSocketV2:
    """Resilient Angel One SmartAPI Binary WebSocket v2 client."""

    CHUNK_SIZE = 100
    SUB_PACE_SEC = 0.25
    MIN_LOGIN_INTERVAL_SEC = 5.0

    def __init__(self, symbols_fn, log=print):
        self.symbols_fn = symbols_fn
        self.log = log
        self.ws = None
        self.stop = False
        self.by_token = {}
        self._session = {}
        self._sub_queue = collections.deque()
        self._last_login_ts = 0.0
        self._day = None

    @staticmethod
    def load_credentials():
        settings = AN._read()
        keys = AN._keys(settings)
        mode = settings.get("mode") or ("angel" if all(keys.values()) else "free")
        return mode, keys

    @staticmethod
    def parse_packet(b):
        """Decode SmartAPI v2 binary tick packet (Mode 1 LTP, Mode 2 Quote, Mode 3 SnapQuote)."""
        if not b or len(b) < 51:
            return None
        mode = b[0]
        token = b[2:27].split(b"\x00", 1)[0].decode("ascii", errors="ignore")
        t_ms, ltp_paise = struct.unpack_from("<qq", b, 35)
        tick = {"token": token, "ltp": ltp_paise / 100.0, "ts": int(t_ms / 1000) if t_ms else int(time.time())}
        if mode >= 2 and len(b) >= 123:
            vol = struct.unpack_from("<q", b, 67)[0]
            o, h, l, c = struct.unpack_from("<qqqq", b, 91)
            tick.update(volume=vol, open=o / 100.0, high=h / 100.0, low=l / 100.0, prev=c / 100.0)
        if mode >= 3 and len(b) >= 139:
            tick["oi"] = struct.unpack_from("<q", b, 131)[0]
        return tick

    def _ensure_daily_session(self, keys):
        """Authenticate and refresh JWT/feedToken once per IST trading day (with login rate-limit)."""
        today = M.now_ist().date()
        if self._session.get("day") == today and self._session.get("feed") and self._session.get("jwt"):
            return
        since_last = time.time() - self._last_login_ts
        if since_last < self.MIN_LOGIN_INTERVAL_SEC:
            time.sleep(self.MIN_LOGIN_INTERVAL_SEC - since_last)
        self._last_login_ts = time.time()
        data = AN._login(keys)
        self._session = {
            "jwt": data["jwtToken"],
            "feed": data["feedToken"],
            "api_key": keys["api_key"],
            "client": keys["client_code"],
            "day": today,
        }
        AN.STATUS["login"] = int(time.time())

    def _enqueue_subscriptions(self):
        symbols = self.symbols_fn()
        tm = AN.token_map(symbols)
        self.by_token = {tok: sym for sym, (ex, tok) in tm.items()}
        by_exch = {}
        for sym, (ex, tok) in tm.items():
            by_exch.setdefault(AN.EXCH[ex], []).append(tok)
        self._sub_queue.clear()
        for ex_type, tokens in by_exch.items():
            for i in range(0, len(tokens), self.CHUNK_SIZE):
                self._sub_queue.append((ex_type, tokens[i:i + self.CHUNK_SIZE]))
        return len(tm)

    def _drain_subscription_queue(self, ws):
        total = 0
        while not self.stop and self._sub_queue:
            ex_type, tok_chunk = self._sub_queue.popleft()
            payload = {
                "correlationID": f"ml_{int(time.time())}",
                "action": 1,
                "params": {"mode": 3, "tokenList": [{"exchangeType": ex_type, "tokens": tok_chunk}]},
            }
            ws.send(json.dumps(payload))
            total += len(tok_chunk)
            if self._sub_queue:
                time.sleep(self.SUB_PACE_SEC)
        _STATE["subscribed"] = total
        AN.STATUS["subscribed"] = total
        self.log(f"smartapi_ws: subscribed {total} symbols (paced queue)")

    def _record_tick(self, tick):
        token = tick.get("token")
        sym = self.by_token.get(token)
        if not sym or not tick.get("ltp"):
            return
        ts = int(tick.get("ts") or time.time())
        ist_day = M.now_ist().date()
        seq = _STATE["ticks"] + 1
        _STATE["ticks"] = seq
        AN.STATUS["ticks"] = seq

        with _CACHE_LOCK:
            if self._day != ist_day:
                LIVE_CANDLES_1M.clear()
                self._day = ist_day
            cur = dict(LIVE_TICKS.get(sym) or {})
            cur.update({k: v for k, v in tick.items() if v is not None and (v or k == "ltp")})
            cur.update(symbol=sym, token=token, ts=ts, seq=seq)
            LIVE_TICKS[sym] = cur

            # Real-time 1m candle aggregation (session hours 09:15-15:30 IST)
            ist_dt = M.now_ist()
            mins = ist_dt.hour * 60 + ist_dt.minute
            if abs(time.time() - ts) < 300 and 555 <= mins <= 930:
                m_ts = (ts // 60) * 60
                sym_bars = LIVE_CANDLES_1M.setdefault(sym, {})
                bar = sym_bars.get(m_ts)
                ltp = float(tick["ltp"])
                vol = int(cur.get("volume") or 0)
                oi = int(cur.get("oi") or 0)
                if bar is None:
                    bar = {"open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": vol, "oi": oi}
                    sym_bars[m_ts] = bar
                else:
                    bar["high"] = max(bar["high"], ltp)
                    bar["low"] = min(bar["low"], ltp)
                    bar["close"] = ltp
                    bar["volume"] = max(bar["volume"], vol)
                    if oi:
                        bar["oi"] = oi
                with _QUEUE_LOCK:
                    _CANDLE_DIRTY[(sym, m_ts)] = {"symbol": sym, "minute_ts": m_ts, **bar, "source": "ws"}

        # Mirror into lab.angel cache so /api/rt/stream and /api/rt/status stay unified
        with AN._LOCK:
            hub_row = AN.HUB.get(sym, {})
            for k in ("ltp", "open", "high", "low", "prev"):
                if cur.get(k):
                    hub_row[k] = cur[k]
            if cur.get("volume") is not None:
                hub_row["vol"] = cur["volume"]
            hub_row["t"] = ts
            hub_row["seq"] = seq
            AN.HUB[sym] = hub_row
            if abs(time.time() - ts) < 300:
                ist_dt = M.now_ist()
                if AN._MIN_DAY["d"] != ist_dt.date():
                    AN.MIN.clear()
                    AN._MIN_DAY["d"] = ist_dt.date()
                if 555 <= ist_dt.hour * 60 + ist_dt.minute <= 930:
                    AN.MIN.setdefault(sym, {})[(ts // 60) * 60] = float(tick["ltp"])

        with _QUEUE_LOCK:
            _TICK_QUEUE.append((sym, token, float(tick["ltp"]), int(cur.get("volume") or 0), int(cur.get("oi") or 0), ts))

    def _keepalive_and_day_rollover(self, ws):
        """Send 25s heartbeats and force session refresh when the IST calendar date changes."""
        start_day = self._session.get("day")
        while not self.stop and self.ws is ws:
            time.sleep(25)
            if M.now_ist().date() != start_day:
                self.log("smartapi_ws: IST day changed; refreshing TOTP session")
                self._session.clear()
                self.close()
                return
            try:
                ws.send("ping")
            except Exception:
                return

    def run_once(self, keys):
        self._ensure_daily_session(keys)
        self._enqueue_subscriptions()
        headers = [
            f"Authorization: Bearer {self._session['jwt']}",
            f"x-api-key: {self._session['api_key']}",
            f"x-client-code: {self._session['client']}",
            f"x-feed-token: {self._session['feed']}",
        ]

        def on_open(ws):
            _STATE.update(connected=True, state="live", since=int(time.time()), error=None)
            AN.STATUS.update(state="live", since=_STATE["since"], error=None)
            threading.Thread(target=self._drain_subscription_queue, args=(ws,), daemon=True).start()
            threading.Thread(target=self._keepalive_and_day_rollover, args=(ws,), daemon=True).start()

        def on_message(ws, msg):
            if self.stop or isinstance(msg, str):
                return
            try:
                tick = self.parse_packet(msg)
                if tick:
                    self._record_tick(tick)
            except Exception:
                pass

        def on_error(ws, err):
            msg = str(err)[:160]
            _STATE["error"] = msg
            AN.STATUS["error"] = msg

        self.ws = websocket.WebSocketApp(
            AN.WS_URL,
            header=headers,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
        )
        self.ws.run_forever()
        _STATE["connected"] = False
        if not self.stop:
            _STATE["state"] = "reconnecting"
            AN.STATUS["state"] = "reconnecting"

    def close(self):
        self.stop = True
        _STATE["connected"] = False
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass


def _db_flusher(log=print):
    """Batch-flush queued ticks and updated 1m candles into SQLite WAL every 1 second."""
    ST.init_db()
    while True:
        time.sleep(1.0)
        ticks_batch = []
        candles_batch = []
        with _QUEUE_LOCK:
            while _TICK_QUEUE:
                ticks_batch.append(_TICK_QUEUE.popleft())
            if _CANDLE_DIRTY:
                candles_batch = list(_CANDLE_DIRTY.values())
                _CANDLE_DIRTY.clear()
        if not ticks_batch and not candles_batch:
            continue
        try:
            n_t = ST.insert_ticks(ticks_batch) if ticks_batch else 0
            n_c = ST.upsert_candles_1m(candles_batch) if candles_batch else 0
            _STATE["last_db_flush"] = int(time.time())
            _STATE["db_rows_written"] += n_t + n_c
        except Exception as e:
            log(f"smartapi_ws db flush error: {e}")


def _clear_state():
    _STATE.update(connected=False, since=None, subscribed=0, error=None)
    with _CACHE_LOCK:
        LIVE_TICKS.clear()
        LIVE_CANDLES_1M.clear()
    AN._clear()


def run(symbols_fn, log=print):
    """Run persistent SmartWebSocketV2 manager in the background with exponential backoff."""
    ST.init_db()
    threading.Thread(target=_db_flusher, kwargs={"log": log}, daemon=True).start()

    backoff = 2.0
    last_mtime = 0.0
    while True:
        try:
            if AN.SETTINGS.exists():
                m = AN.SETTINGS.stat().st_mtime
                if last_mtime and m != last_mtime:
                    _WAKE.set()
                last_mtime = m
        except Exception:
            pass

        mode, keys = SmartWebSocketV2.load_credentials()
        has_creds = all(keys.values())
        if mode != "angel" or not has_creds or websocket is None:
            if _STATE["state"] not in ("free", "unconfigured"):
                _clear_state()
            st_name = "free" if mode == "free" else ("unconfigured" if not has_creds else "library missing")
            _STATE["state"] = st_name
            AN.STATUS["state"] = "free" if not has_creds or mode == "free" else "library missing"
            if _WAKE.wait(1.0):
                _WAKE.clear()
                backoff = 2.0
            continue

        client = SmartWebSocketV2(symbols_fn, log=log)
        _CUR_CLIENT["ws"] = client
        try:
            _STATE["state"] = "connecting"
            AN.STATUS["state"] = "connecting"
            client.run_once(keys)
            backoff = 2.0
        except Exception as e:
            _STATE.update(connected=False, state="error", error=str(e)[:160])
            AN.STATUS.update(state="error", error=_STATE["error"])
            log(f"smartapi_ws error: {str(e)[:120]}")
        finally:
            _CUR_CLIENT["ws"] = None

        if _WAKE.wait(backoff):
            _WAKE.clear()
            backoff = 2.0
        else:
            backoff = min(backoff * 2.0, 120.0)
