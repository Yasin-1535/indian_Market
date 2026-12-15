"""Live prices from YOUR OWN Angel One SmartAPI account (optional).

Two ways to get prices, chosen on the page (button "Live prices", bottom right):
  free   - the default. Public data polled every few seconds (Yahoo Finance charts, NSE's public website).
  angel  - your own Angel One SmartAPI keys: one WebSocket 2.0 connection streams every tick for ~500 stocks
           and the indices, pushed to the page every 250 ms.

Your keys are saved only on this computer, in data/settings.json (the data/ folder is never uploaded to GitHub:
see .gitignore). They are sent to one place only: Angel One's own login server. They are never printed, logged,
or sent back to the page. Market data only: this module never places orders."""
import base64
import hashlib
import hmac
import json
import os
import struct
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

try:
    import websocket                       # websocket-client (in requirements.txt)
except ImportError:                        # an older install: run install.bat / install.sh again
    websocket = None

from sm import market as M


def _writable_data_dir():
    if os.environ.get("MARKETLAB_DATA_DIR"):
        return Path(os.environ["MARKETLAB_DATA_DIR"])
    if os.environ.get("VERCEL"):
        return Path("/tmp/marketlab_data") if os.name != "nt" else Path(tempfile.gettempdir()) / "marketlab_data"
    return M.DATA


_DATA_DIR = _writable_data_dir()
SETTINGS = _DATA_DIR / "settings.json"
OLD_SECRETS = _DATA_DIR / "secrets.json"       # earlier versions kept the keys here; still read
DIR = _DATA_DIR / "angel"
DIR.mkdir(parents=True, exist_ok=True)
TOKENS = DIR / "tokens.json"
SCRIP_URL = "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"
LOGIN_URL = "https://apiconnect.angelone.in/rest/auth/angelbroking/user/v1/loginByPassword"
WS_URL = "wss://smartapisocket.angelone.in/smart-stream"
INDEX_TOKENS = {"NIFTY": ("NSE", "99926000"), "BANKNIFTY": ("NSE", "99926009"), "FINNIFTY": ("NSE", "99926037"),
                "MIDCPNIFTY": ("NSE", "99926074"), "SENSEX": ("BSE", "99919000")}
EXCH = {"NSE": 1, "BSE": 3}
FIELDS = ("api_key", "client_code", "mpin", "totp_secret")

HUB = {}            # symbol -> {"ltp", "open", "high", "low", "prev", "vol", "t"}
MIN = {}            # symbol -> {minute_start_epoch: last price in that minute}  (today's 1-minute closes from live ticks)
_MIN_DAY = {"d": None}
STATUS = {"state": "free", "since": None, "ticks": 0, "error": None, "subscribed": 0, "login": None}
_SESSION = {}
_LOCK = threading.Lock()
_WAKE = threading.Event()
_CUR = {"feed": None}


# ----------------------------------------------------------------------------- settings (kept on this computer only)
def _read():
    for p in (SETTINGS, OLD_SECRETS):
        try:
            d = json.loads(p.read_text())
            if isinstance(d, dict):
                return d
        except Exception:
            pass
    return {}


def _keys(d=None):
    a = (d if d is not None else _read()).get("angel") or {}
    return {k: str(a.get(k) or os.environ.get(f"ANGEL_{k.upper()}") or "").strip() for k in FIELDS}


def has_keys(d=None):
    return all(_keys(d).values())


def mode():
    if os.environ.get("VERCEL"):
        return "free"
    d = _read()
    m = d.get("mode")
    if m in ("free", "angel"):
        return m
    return "angel" if has_keys(d) else "free"


def enabled():
    return mode() == "angel" and has_keys()


def _write(d):
    SETTINGS.parent.mkdir(parents=True, exist_ok=True)
    tmp = SETTINGS.with_suffix(".tmp")
    tmp.write_text(json.dumps(d, indent=1))
    try:
        os.chmod(tmp, 0o600)                 # readable only by you (no effect on Windows)
    except Exception:
        pass
    os.replace(tmp, SETTINGS)
    if OLD_SECRETS.exists():                 # one place for the keys from now on
        try:
            old = json.loads(OLD_SECRETS.read_text())
            if "angel" in old:
                old.pop("angel")
                if old:
                    OLD_SECRETS.write_text(json.dumps(old, indent=1))
                else:
                    OLD_SECRETS.unlink()
        except Exception:
            pass


def public_status():
    """What the page may see: the mode and the feed state. Never a key, not even part of one."""
    return {"mode": mode(), "has_keys": has_keys(), "state": STATUS["state"], "error": STATUS["error"],
            "subscribed": STATUS["subscribed"], "ticks": STATUS["ticks"], "since": STATUS["since"],
            "library": websocket is not None}


def set_mode(m):
    if m not in ("free", "angel"):
        raise ValueError("mode must be free or angel")
    if m == "angel" and not has_keys():
        raise ValueError("Save your Angel One keys first.")
    d = dict(_read())
    d["mode"] = m
    if has_keys(d):
        d["angel"] = _keys(d)
    else:
        d.pop("angel", None)
    _write(d)
    restart()


def save_keys(k):
    """Check the keys with a real Angel One login first; save them only if Angel One accepts them."""
    keys = {f: str(k.get(f, "")).strip() for f in FIELDS}
    missing = [f for f, v in keys.items() if not v]
    if missing:
        raise ValueError("Fill in every box: " + ", ".join(missing).replace("_", " "))
    if websocket is None:
        raise ValueError("A library is missing. Close the dashboard, run install.bat (Windows) or install.sh (Mac) again, then start it.")
    _login(keys)                             # raises with Angel One's own message when the keys are wrong
    d = dict(_read())
    d["mode"] = "angel"
    d["angel"] = keys
    _write(d)
    restart()


def forget_keys():
    d = dict(_read())
    d["mode"] = "free"
    d.pop("angel", None)
    _write(d)
    restart()


TRADING_DEFAULTS = {
    "capital_base": 100000.0,
    "allocation_pct": 10.0,
    "telegram_bot_token": "",
    "telegram_chat_id": "",
    "whatsapp_target": "",
    "webhook_url": "",
}


def trading_settings(redact=True):
    """Return position sizing and alert dispatch settings from data/settings.json or env vars."""
    d = _read()
    cap = float(d.get("capital_base") or os.environ.get("CAPITAL_BASE") or TRADING_DEFAULTS["capital_base"])
    alloc = float(d.get("allocation_pct") or os.environ.get("ALLOCATION_PCT") or TRADING_DEFAULTS["allocation_pct"])
    tok = str(d.get("telegram_bot_token") or os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
    out = {
        "capital_base": max(1000.0, cap),
        "allocation_pct": min(100.0, max(0.5, alloc)),
        "telegram_chat_id": str(d.get("telegram_chat_id") or os.environ.get("TELEGRAM_CHAT_ID") or "").strip(),
        "whatsapp_target": str(d.get("whatsapp_target") or os.environ.get("WHATSAPP_TARGET") or "").strip(),
        "webhook_url": str(d.get("webhook_url") or os.environ.get("WEBHOOK_URL") or "").strip(),
        "has_telegram_token": bool(tok),
    }
    if redact:
        out["telegram_token_hint"] = ("..." + tok[-4:]) if len(tok) >= 6 else ("saved" if tok else "")
    else:
        out["telegram_bot_token"] = tok
    return out


def save_trading_settings(patch):
    """Validate and persist sizing and alert dispatch fields in data/settings.json without touching Angel keys."""
    d = dict(_read())
    if "capital_base" in patch and patch["capital_base"] not in (None, ""):
        cap = float(patch["capital_base"])
        if cap < 1000:
            raise ValueError("capital_base must be at least ₹1,000")
        d["capital_base"] = round(cap, 2)
    if "allocation_pct" in patch and patch["allocation_pct"] not in (None, ""):
        alloc = float(patch["allocation_pct"])
        if not (0.5 <= alloc <= 100.0):
            raise ValueError("allocation_pct must be between 0.5% and 100%")
        d["allocation_pct"] = round(alloc, 2)
    if patch.get("clear_telegram_token"):
        d["telegram_bot_token"] = ""
    elif "telegram_bot_token" in patch and str(patch["telegram_bot_token"]).strip():
        d["telegram_bot_token"] = str(patch["telegram_bot_token"]).strip()
    for field in ("telegram_chat_id", "whatsapp_target", "webhook_url"):
        if field in patch and patch[field] is not None:
            d[field] = str(patch[field]).strip()
    _write(d)
    return trading_settings(redact=True)


def resolve_token(symbol, fetch_if_missing=False):
    """Look up NSE EQ Angel token from local tokens.json (downloading only if requested)."""
    sym = str(symbol or "").upper().strip()
    if sym in INDEX_TOKENS:
        return INDEX_TOKENS[sym][1]
    if not TOKENS.exists():
        if not fetch_if_missing:
            return ""
        token_map([sym])
    try:
        m = json.loads(TOKENS.read_text())
        if sym in m:
            return str(m[sym])
        if fetch_if_missing:
            tm = token_map([sym])
            if sym in tm:
                return str(tm[sym][1])
    except Exception:
        pass
    return ""


# ----------------------------------------------------------------------------- Angel One login and feed
def _totp(secret):
    sec = secret.replace(" ", "").upper()
    try:
        key = base64.b32decode(sec + "=" * (-len(sec) % 8))
    except Exception:
        raise ValueError("The TOTP secret is not valid. Copy the text key shown under the QR code on smartapi.angelone.in/enable-totp.")
    h = hmac.new(key, struct.pack(">Q", int(time.time()) // 30), hashlib.sha1).digest()
    o = h[-1] & 15
    return str((struct.unpack(">I", h[o:o + 4])[0] & 0x7fffffff) % 1000000).zfill(6)


def _login(s):
    headers = {"Content-Type": "application/json", "Accept": "application/json", "X-UserType": "USER", "X-SourceID": "WEB",
               "X-ClientLocalIP": "127.0.0.1", "X-ClientPublicIP": "127.0.0.1", "X-MACAddress": "00:00:00:00:00:00", "X-PrivateKey": s["api_key"]}
    body = json.dumps({"clientcode": s["client_code"], "password": s["mpin"], "totp": _totp(s["totp_secret"])}).encode()
    try:
        r = json.loads(urllib.request.urlopen(urllib.request.Request(LOGIN_URL, data=body, headers=headers), timeout=20).read())
    except Exception as e:
        raise ValueError(f"Could not reach Angel One ({str(e)[:80]}). Check your internet connection.")
    if not r.get("status") or not (r.get("data") or {}).get("feedToken"):
        raise ValueError(f"Angel One refused the login: {r.get('message') or 'unknown reason'} {r.get('errorcode') or ''}".strip())
    return r["data"]


def login():
    s = _keys()
    d = _login(s)
    _SESSION.update(jwt=d["jwtToken"], feed=d["feedToken"], api_key=s["api_key"], client=s["client_code"], day=M.now_ist().date())
    STATUS["login"] = int(time.time())


def token_map(symbols):
    """NSE cash symbol -> Angel token, from Angel's instrument list (refreshed once a day)."""
    if not TOKENS.exists() or time.time() - TOKENS.stat().st_mtime > 20 * 3600:
        d = json.loads(urllib.request.urlopen(SCRIP_URL, timeout=120).read())
        m = {x["symbol"][:-3]: x["token"] for x in d if x.get("exch_seg") == "NSE" and str(x.get("symbol", "")).endswith("-EQ")}
        TOKENS.write_text(json.dumps(m))
    m = json.loads(TOKENS.read_text())
    out = {k: v for k, v in INDEX_TOKENS.items()}
    for s in symbols:
        if s in m:
            out[s] = ("NSE", m[s])
    return out


def _parse(b):
    """WebSocket 2.0 binary tick (little-endian). Prices arrive in paise."""
    mode_ = b[0]
    token = b[2:27].split(b"\x00", 1)[0].decode()
    t_ms, ltp = struct.unpack_from("<qq", b, 35)
    tick = {"token": token, "ltp": ltp / 100, "t": t_ms / 1000}
    if mode_ >= 2 and len(b) >= 123:
        vol = struct.unpack_from("<q", b, 67)[0]
        o, h, l, c = struct.unpack_from("<qqqq", b, 91)
        tick.update(vol=vol, open=o / 100, high=h / 100, low=l / 100, prev=c / 100)
    return tick


class Feed:
    def __init__(self, symbols, log=print):
        self.symbols, self.log = symbols, log
        self.by_token, self.ws, self.stop = {}, None, False

    def _subscribe(self, ws):
        tm = token_map(self.symbols)
        self.by_token = {tok: sym for sym, (ex, tok) in tm.items()}
        groups = {}
        for sym, (ex, tok) in tm.items():
            groups.setdefault(EXCH[ex], []).append(tok)
        lst = [{"exchangeType": k, "tokens": v} for k, v in groups.items()]
        ws.send(json.dumps({"correlationID": "marketlab01", "action": 1, "params": {"mode": 2, "tokenList": lst}}))
        STATUS["subscribed"] = len(tm)
        self.log(f"live feed: subscribed {len(tm)} symbols")

    def _on_message(self, ws, msg):
        if self.stop or isinstance(msg, str):
            return                               # "pong" or an error text
        try:
            k = _parse(msg)
        except Exception:
            return
        sym = self.by_token.get(k.pop("token"))
        if not sym:
            return
        with _LOCK:
            cur = HUB.get(sym, {})
            cur.update({kk: v for kk, v in k.items() if v or kk == "ltp"})
            cur["seq"] = STATUS["ticks"]
            HUB[sym] = cur
            # record the 1-minute close from live ticks (exchange time, session hours only)
            t = k.get("t") or time.time()
            if abs(time.time() - t) < 300 and k.get("ltp"):
                ist = M.now_ist()
                if _MIN_DAY["d"] != ist.date():
                    MIN.clear(); _MIN_DAY["d"] = ist.date()
                mins = ist.hour * 60 + ist.minute
                if 555 <= mins <= 930:
                    MIN.setdefault(sym, {})[int(t) // 60 * 60] = k["ltp"]
        STATUS["ticks"] += 1

    def _ping(self):
        while not self.stop and self.ws:
            time.sleep(25)
            try:
                self.ws.send("ping")
            except Exception:
                return

    def close(self):
        self.stop = True
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass

    def run_once(self):
        if _SESSION.get("day") != M.now_ist().date():
            STATUS["state"] = "connecting"
            login()
        headers = [f"Authorization: Bearer {_SESSION['jwt']}", f"x-api-key: {_SESSION['api_key']}",
                   f"x-client-code: {_SESSION['client']}", f"x-feed-token: {_SESSION['feed']}"]

        def on_open(ws):
            STATUS.update(state="live", since=int(time.time()), error=None)
            self._subscribe(ws)
            threading.Thread(target=self._ping, daemon=True).start()

        def on_error(ws, e):
            STATUS["error"] = str(e)[:160]

        self.ws = websocket.WebSocketApp(WS_URL, header=headers, on_open=on_open, on_message=self._on_message, on_error=on_error)
        self.ws.run_forever()
        if not self.stop:
            STATUS["state"] = "reconnecting"


def _clear():
    with _LOCK:
        HUB.clear()
        MIN.clear()
    STATUS.update(since=None, subscribed=0, error=None)


def restart():
    """Apply a new choice at once: drop the current connection; the run loop picks up the new mode and keys."""
    _SESSION.clear()
    f = _CUR.get("feed")
    if f:
        f.close()
    _clear()
    STATUS["state"] = "connecting" if enabled() else "free"
    _WAKE.set()


def run(symbols_fn, log=print):
    """Keep the feed up while the Angel One mode is on: log in each morning, reconnect with back-off.
    In the free mode it just waits, so switching on the page takes effect without a restart."""
    wait = 2
    while True:
        if not enabled() or websocket is None:
            if STATUS["state"] not in ("free",) and not enabled():
                _clear()
            STATUS["state"] = "free" if not enabled() else "library missing"
            _WAKE.wait(5)
            _WAKE.clear()
            continue
        try:
            f = _CUR["feed"] = Feed(symbols_fn(), log)
            f.run_once()
            wait = 2
        except Exception as e:
            if enabled():
                STATUS.update(state="error", error=str(e)[:160])
                log(f"live feed error: {str(e)[:120]}")
            _SESSION.pop("day", None)
        finally:
            _CUR["feed"] = None
        if _WAKE.wait(wait):
            _WAKE.clear()
            wait = 2
            continue
        wait = min(wait * 2, 120)


def minute_closes(sym):
    """Today's 1-minute closes for `sym` built from Angel One live ticks: {minute_epoch: close}, or {}."""
    with _LOCK:
        return dict(MIN.get(sym) or {})


def snapshot(since=-1):
    """Ticks changed after sequence number `since` (all of them when since < 0)."""
    with _LOCK:
        if since < 0:
            return {s: dict(v) for s, v in HUB.items()}
        return {s: dict(v) for s, v in HUB.items() if v.get("seq", 0) > since}
