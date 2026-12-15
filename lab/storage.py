"""SQLite WAL storage layer for ticks, real-time 1m candles, point-in-time universe snapshots,
and corporate actions (data/market_lab.db)."""
import json
import os
import sqlite3
import tempfile
import threading
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

from sm import market as M


def _default_db_path():
    if os.environ.get("MARKETLAB_DATA_DIR"):
        return Path(os.environ["MARKETLAB_DATA_DIR"]) / "market_lab.db"
    if os.environ.get("VERCEL"):
        tmp_dir = Path("/tmp/marketlab_data") if os.name != "nt" else Path(tempfile.gettempdir()) / "marketlab_data"
        return tmp_dir / "market_lab.db"
    return M.DATA / "market_lab.db"


DB_PATH = _default_db_path()
_INIT_LOCK = threading.Lock()
_INITIALIZED = set()

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;

CREATE TABLE IF NOT EXISTS ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    token TEXT,
    ltp REAL NOT NULL,
    volume INTEGER DEFAULT 0,
    oi INTEGER DEFAULT 0,
    timestamp INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ticks_symbol_ts ON ticks(symbol, timestamp);
CREATE INDEX IF NOT EXISTS idx_ticks_ts ON ticks(timestamp);

CREATE TABLE IF NOT EXISTS candles_1m (
    symbol TEXT NOT NULL,
    minute_ts INTEGER NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume INTEGER DEFAULT 0,
    oi INTEGER DEFAULT 0,
    source TEXT DEFAULT 'ws',
    PRIMARY KEY (symbol, minute_ts)
);
CREATE INDEX IF NOT EXISTS idx_candles_1m_ts ON candles_1m(minute_ts);

CREATE TABLE IF NOT EXISTS universe_snapshots (
    symbol TEXT NOT NULL,
    universe TEXT NOT NULL,
    start_date TEXT NOT NULL,
    end_date TEXT NOT NULL,
    source TEXT DEFAULT 'nse',
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (symbol, universe, start_date)
);
CREATE INDEX IF NOT EXISTS idx_universe_range ON universe_snapshots(universe, start_date, end_date);

CREATE TABLE IF NOT EXISTS corporate_actions (
    symbol TEXT NOT NULL,
    ex_date TEXT NOT NULL,
    action_type TEXT NOT NULL,
    subject TEXT NOT NULL,
    multiplier REAL NOT NULL,
    cash_amount REAL DEFAULT 0.0,
    pct_of_close REAL DEFAULT 0.0,
    PRIMARY KEY (symbol, ex_date, action_type, subject)
);
CREATE INDEX IF NOT EXISTS idx_corp_sym_date ON corporate_actions(symbol, ex_date);

CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    token TEXT DEFAULT '',
    strategy TEXT NOT NULL,
    mode TEXT NOT NULL,
    status TEXT NOT NULL,
    qty INTEGER NOT NULL,
    planned_entry REAL NOT NULL,
    actual_fill REAL,
    slippage REAL DEFAULT 0.0,
    initial_sl REAL NOT NULL,
    trailing_sl REAL NOT NULL,
    target_3r REAL,
    broker_order_id TEXT DEFAULT '',
    gtt_rule_id TEXT DEFAULT '',
    charges_est REAL DEFAULT 0.0,
    realized_pnl REAL DEFAULT 0.0,
    opened_at INTEGER NOT NULL,
    closed_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_trades_status ON trades(status, opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_trades_symbol ON trades(symbol, status);

CREATE TABLE IF NOT EXISTS alert_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_date TEXT NOT NULL,
    scan_type TEXT NOT NULL,
    symbol TEXT NOT NULL,
    strategy TEXT NOT NULL,
    payload TEXT DEFAULT '',
    channels TEXT DEFAULT '',
    sent_at INTEGER NOT NULL,
    UNIQUE(alert_date, scan_type, symbol, strategy)
);
CREATE INDEX IF NOT EXISTS idx_alert_logs_date ON alert_logs(alert_date, scan_type);
"""


def connect(db_path=None):
    """Open a WAL-enabled SQLite connection safe for concurrent multi-thread reads/writes."""
    path = Path(db_path) if db_path else DB_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=15.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def init_db(db_path=None):
    """Create all tables and indexes idempotently and return the database Path."""
    path = Path(db_path) if db_path else DB_PATH
    key = str(path.resolve())
    with _INIT_LOCK:
        with connect(path) as conn:
            conn.executescript(SCHEMA_SQL)
        _INITIALIZED.add(key)
    return path


def _ensure_init(db_path=None):
    path = Path(db_path) if db_path else DB_PATH
    if str(path.resolve()) not in _INITIALIZED:
        init_db(path)
    return path


def insert_ticks(rows, db_path=None):
    """Batch-insert tick tuples/dicts: (symbol, token, ltp, volume, oi, timestamp)."""
    if not rows:
        return 0
    path = _ensure_init(db_path)
    params = [
        (
            r["symbol"],
            r.get("token"),
            float(r["ltp"]),
            int(r.get("volume") or 0),
            int(r.get("oi") or 0),
            int(r["timestamp"]),
        )
        if isinstance(r, dict)
        else (str(r[0]), r[1], float(r[2]), int(r[3] or 0), int(r[4] or 0), int(r[5]))
        for r in rows
    ]
    with connect(path) as conn:
        conn.executemany(
            "INSERT INTO ticks (symbol, token, ltp, volume, oi, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
            params,
        )
    return len(params)


def upsert_candles_1m(rows, db_path=None):
    """Batch-upsert 1-minute OHLCV+OI candles aggregated from live ticks."""
    if not rows:
        return 0
    path = _ensure_init(db_path)
    params = [
        (
            r["symbol"],
            int(r["minute_ts"]),
            float(r["open"]),
            float(r["high"]),
            float(r["low"]),
            float(r["close"]),
            int(r.get("volume") or 0),
            int(r.get("oi") or 0),
            str(r.get("source") or "ws"),
        )
        if isinstance(r, dict)
        else (
            str(r[0]),
            int(r[1]),
            float(r[2]),
            float(r[3]),
            float(r[4]),
            float(r[5]),
            int(r[6] or 0),
            int(r[7] or 0),
            str(r[8] if len(r) > 8 else "ws"),
        )
        for r in rows
    ]
    with connect(path) as conn:
        conn.executemany(
            """
            INSERT INTO candles_1m (symbol, minute_ts, open, high, low, close, volume, oi, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(symbol, minute_ts) DO UPDATE SET
                high = MAX(candles_1m.high, excluded.high),
                low = MIN(candles_1m.low, excluded.low),
                close = excluded.close,
                volume = MAX(candles_1m.volume, excluded.volume),
                oi = CASE WHEN excluded.oi > 0 THEN excluded.oi ELSE candles_1m.oi END,
                source = excluded.source
            """,
            params,
        )
    return len(params)


def replace_universe_snapshots(rows, universe=None, db_path=None):
    """Store point-in-time universe constituent date ranges."""
    path = _ensure_init(db_path)
    params = [
        (
            r["symbol"],
            r["universe"],
            r["start_date"],
            r["end_date"],
            r.get("source", "nse"),
            int(r["updated_at"]),
        )
        if isinstance(r, dict)
        else r
        for r in rows
    ]
    with connect(path) as conn:
        if universe:
            conn.execute("DELETE FROM universe_snapshots WHERE universe = ?", (universe,))
        if params:
            conn.executemany(
                """
                INSERT OR REPLACE INTO universe_snapshots
                (symbol, universe, start_date, end_date, source, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                params,
            )
    return len(params)


def active_universe_on(date_str, universe="NIFTY500_PIT", db_path=None):
    """Return set of symbols active in `universe` on ISO date `date_str`."""
    path = _ensure_init(db_path)
    with connect(path) as conn:
        cur = conn.execute(
            """
            SELECT DISTINCT symbol FROM universe_snapshots
            WHERE universe = ? AND start_date <= ? AND end_date >= ?
            """,
            (universe, date_str, date_str),
        )
        return {row["symbol"] for row in cur.fetchall()}


def get_universe_ranges(universe="NIFTY500_PIT", db_path=None):
    """Return dict[symbol] -> list[(start_date, end_date)] for fast in-memory PIT filtering."""
    path = _ensure_init(db_path)
    out = {}
    with connect(path) as conn:
        cur = conn.execute(
            "SELECT symbol, start_date, end_date FROM universe_snapshots WHERE universe = ? ORDER BY symbol, start_date",
            (universe,),
        )
        for row in cur.fetchall():
            out.setdefault(row["symbol"], []).append((row["start_date"], row["end_date"]))
    return out


def upsert_corporate_actions(rows, db_path=None):
    """Insert or update split, bonus, and extraordinary dividend (>2%) corporate actions."""
    if not rows:
        return 0
    path = _ensure_init(db_path)
    params = [
        (
            r["symbol"],
            r["ex_date"],
            r["action_type"],
            r["subject"],
            float(r["multiplier"]),
            float(r.get("cash_amount") or 0.0),
            float(r.get("pct_of_close") or 0.0),
        )
        if isinstance(r, dict)
        else r
        for r in rows
    ]
    with connect(path) as conn:
        conn.executemany(
            """
            INSERT OR REPLACE INTO corporate_actions
            (symbol, ex_date, action_type, subject, multiplier, cash_amount, pct_of_close)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            params,
        )
    return len(params)


def get_corporate_actions(symbol=None, db_path=None):
    """Fetch stored corporate actions (all symbols or a single symbol) ordered by ex_date."""
    path = _ensure_init(db_path)
    with connect(path) as conn:
        if symbol:
            cur = conn.execute(
                "SELECT * FROM corporate_actions WHERE symbol = ? ORDER BY ex_date ASC",
                (symbol,),
            )
        else:
            cur = conn.execute("SELECT * FROM corporate_actions ORDER BY symbol ASC, ex_date ASC")
        return [dict(r) for r in cur.fetchall()]


def _session_bounds_ist(day_iso):
    d = datetime.fromisoformat(day_iso)
    start = datetime(d.year, d.month, d.day, 9, 15, tzinfo=M.IST)
    end = datetime(d.year, d.month, d.day, 15, 30, tzinfo=M.IST)
    return int(start.timestamp()), int(end.timestamp())


def replay_dates_from_db(min_minutes=10, db_path=None):
    """Return ISO dates present in `candles_1m` (or `ticks`) suitable for Smart Money Replay."""
    path = _ensure_init(db_path)
    dates = set()
    with connect(path) as conn:
        rows = conn.execute(
            """
            SELECT DATE(minute_ts, 'unixepoch', '+5 hours', '+30 minutes') AS ist_day,
                   COUNT(DISTINCT minute_ts) AS mins
            FROM candles_1m
            GROUP BY ist_day
            HAVING mins >= ?
            """,
            (int(min_minutes),),
        ).fetchall()
        dates.update(r["ist_day"] for r in rows if r["ist_day"])
        t_rows = conn.execute(
            """
            SELECT DATE(timestamp, 'unixepoch', '+5 hours', '+30 minutes') AS ist_day,
                   COUNT(DISTINCT timestamp / 60) AS mins
            FROM ticks
            GROUP BY ist_day
            HAVING mins >= ?
            """,
            (int(min_minutes),),
        ).fetchall()
        dates.update(r["ist_day"] for r in t_rows if r["ist_day"])
    today = M.now_ist().date().isoformat()
    if M.is_open() and today in dates:
        dates.discard(today)
    return sorted(dates, reverse=True)


def load_session_candles(day_iso, interval_min=5, db_path=None):
    """Query historical 1m or 5m OHLC slices for `day_iso` (IST session) from data/market_lab.db.

    Falls back to aggregating `ticks` when `candles_1m` has no rows for a symbol on that date.
    Returns dict[symbol] -> DataFrame indexed by UTC/IST Timestamps with open/high/low/close/volume.
    """
    path = _ensure_init(db_path)
    t_start, t_end = _session_bounds_ist(day_iso)
    with connect(path) as conn:
        rows = conn.execute(
            """
            SELECT symbol, minute_ts, open, high, low, close, volume
            FROM candles_1m
            WHERE minute_ts >= ? AND minute_ts < ?
            ORDER BY symbol ASC, minute_ts ASC
            """,
            (t_start, t_end),
        ).fetchall()

        if not rows:
            t_rows = conn.execute(
                """
                SELECT symbol, (timestamp / 60) * 60 AS minute_ts, ltp, volume, timestamp
                FROM ticks
                WHERE timestamp >= ? AND timestamp < ?
                ORDER BY symbol ASC, timestamp ASC
                """,
                (t_start, t_end),
            ).fetchall()
            if not t_rows:
                return {}
            df_t = pd.DataFrame([dict(r) for r in t_rows])
            agg = df_t.groupby(["symbol", "minute_ts"], sort=True).agg(
                open=("ltp", "first"),
                high=("ltp", "max"),
                low=("ltp", "min"),
                close=("ltp", "last"),
                volume=("volume", "max"),
            ).reset_index()
        else:
            agg = pd.DataFrame([dict(r) for r in rows])

    if agg.empty:
        return {}

    out = {}
    step_sec = max(1, int(interval_min)) * 60
    for sym, grp in agg.groupby("symbol"):
        if step_sec > 60:
            grp = grp.copy()
            grp["bucket"] = t_start + ((grp["minute_ts"] - t_start) // step_sec) * step_sec
            grp = grp.groupby("bucket", sort=True).agg(
                open=("open", "first"),
                high=("high", "max"),
                low=("low", "min"),
                close=("close", "last"),
                volume=("volume", "sum"),
            )
            idx = pd.to_datetime(grp.index, unit="s", utc=True).tz_convert(M.IST)
        else:
            grp = grp.set_index("minute_ts")[["open", "high", "low", "close", "volume"]]
            idx = pd.to_datetime(grp.index, unit="s", utc=True).tz_convert(M.IST)
        grp.index = idx
        out[sym] = grp[["open", "high", "low", "close", "volume"]].astype(float)
    return out


_TRADE_COLS = (
    "symbol", "token", "strategy", "mode", "status", "qty",
    "planned_entry", "actual_fill", "slippage", "initial_sl", "trailing_sl",
    "target_3r", "broker_order_id", "gtt_rule_id", "charges_est", "realized_pnl",
    "opened_at", "closed_at",
)


def insert_trade(trade, db_path=None):
    """Insert a staged/open/closed trade row into `trades` and return the created record."""
    path = _ensure_init(db_path)
    now_ts = int(time.time())
    row = {
        "symbol": str(trade["symbol"]).upper().strip(),
        "token": str(trade.get("token") or ""),
        "strategy": str(trade.get("strategy") or "VCP tightening break"),
        "mode": str(trade.get("mode") or "PAPER").upper(),
        "status": str(trade.get("status") or "OPEN").upper(),
        "qty": int(trade["qty"]),
        "planned_entry": float(trade["planned_entry"]),
        "actual_fill": float(trade["actual_fill"]) if trade.get("actual_fill") is not None else None,
        "slippage": float(trade.get("slippage") or 0.0),
        "initial_sl": float(trade["initial_sl"]),
        "trailing_sl": float(trade.get("trailing_sl") if trade.get("trailing_sl") is not None else trade["initial_sl"]),
        "target_3r": float(trade["target_3r"]) if trade.get("target_3r") is not None else None,
        "broker_order_id": str(trade.get("broker_order_id") or ""),
        "gtt_rule_id": str(trade.get("gtt_rule_id") or ""),
        "charges_est": float(trade.get("charges_est") or 0.0),
        "realized_pnl": float(trade.get("realized_pnl") or 0.0),
        "opened_at": int(trade.get("opened_at") or now_ts),
        "closed_at": int(trade["closed_at"]) if trade.get("closed_at") is not None else None,
    }
    placeholders = ", ".join("?" for _ in _TRADE_COLS)
    cols = ", ".join(_TRADE_COLS)
    with connect(path) as conn:
        cur = conn.execute(
            f"INSERT INTO trades ({cols}) VALUES ({placeholders})",
            tuple(row[c] for c in _TRADE_COLS),
        )
        tid = cur.lastrowid
        created = conn.execute("SELECT * FROM trades WHERE id = ?", (tid,)).fetchone()
    return dict(created)


def get_trade(trade_id, db_path=None):
    """Fetch one trade row by ID, or None if missing."""
    path = _ensure_init(db_path)
    with connect(path) as conn:
        r = conn.execute("SELECT * FROM trades WHERE id = ?", (int(trade_id),)).fetchone()
    return dict(r) if r else None


def list_trades(status=None, db_path=None):
    """List trades ordered newest first, optionally filtered by status."""
    path = _ensure_init(db_path)
    with connect(path) as conn:
        if status:
            rows = conn.execute(
                "SELECT * FROM trades WHERE status = ? ORDER BY opened_at DESC, id DESC",
                (str(status).upper(),),
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM trades ORDER BY opened_at DESC, id DESC").fetchall()
    return [dict(r) for r in rows]


def update_trade(trade_id, updates, db_path=None):
    """Update allowed fields on a trade row and return the updated record."""
    allowed = {
        "status", "qty", "actual_fill", "slippage", "trailing_sl", "target_3r",
        "broker_order_id", "gtt_rule_id", "charges_est", "realized_pnl", "closed_at",
    }
    clean = {k: v for k, v in updates.items() if k in allowed}
    if not clean:
        return get_trade(trade_id, db_path=db_path)
    path = _ensure_init(db_path)
    assignments = ", ".join(f"{k} = ?" for k in clean)
    params = list(clean.values()) + [int(trade_id)]
    with connect(path) as conn:
        conn.execute(f"UPDATE trades SET {assignments} WHERE id = ?", params)
        r = conn.execute("SELECT * FROM trades WHERE id = ?", (int(trade_id),)).fetchone()
    return dict(r) if r else None


def delete_trade(trade_id, db_path=None):
    """Delete a trade row by ID. Returns True if a row was removed."""
    path = _ensure_init(db_path)
    with connect(path) as conn:
        cur = conn.execute("DELETE FROM trades WHERE id = ?", (int(trade_id),))
    return cur.rowcount > 0


def has_alert_sent(alert_date, scan_type, symbol, strategy, db_path=None):
    """Return True if an alert for (date, scan_type, symbol, strategy) is already logged."""
    path = _ensure_init(db_path)
    with connect(path) as conn:
        r = conn.execute(
            """
            SELECT 1 FROM alert_logs
            WHERE alert_date = ? AND scan_type = ? AND symbol = ? AND strategy = ?
            LIMIT 1
            """,
            (str(alert_date), str(scan_type), str(symbol).upper(), str(strategy)),
        ).fetchone()
    return r is not None


def log_alert(alert_date, scan_type, symbol, strategy, payload="", channels=None, sent_at=None, db_path=None):
    """Insert an alert_logs record. Deduplicates via UNIQUE(alert_date, scan_type, symbol, strategy);
    returns True if inserted, False if already present (duplicate suppressed)."""
    path = _ensure_init(db_path)
    ts = int(sent_at or time.time())
    ch_str = json.dumps(channels) if isinstance(channels, (list, dict)) else str(channels or "")
    pl_str = json.dumps(payload, default=str) if isinstance(payload, (list, dict)) else str(payload or "")
    with connect(path) as conn:
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO alert_logs (alert_date, scan_type, symbol, strategy, payload, channels, sent_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (str(alert_date), str(scan_type), str(symbol).upper(), str(strategy), pl_str, ch_str, ts),
        )
    return cur.rowcount > 0


def recent_alert_logs(limit=30, db_path=None):
    """Fetch recent alert_logs rows newest first."""
    path = _ensure_init(db_path)
    with connect(path) as conn:
        rows = conn.execute(
            "SELECT * FROM alert_logs ORDER BY sent_at DESC, id DESC LIMIT ?",
            (int(limit),),
        ).fetchall()
    return [dict(r) for r in rows]


if __name__ == "__main__":
    p = init_db()
    with connect(p) as c:
        mode = c.execute("PRAGMA journal_mode;").fetchone()[0]
        tables = [r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall()]
    print(f"DB initialized at {p} (journal_mode={mode}), tables={tables}")
