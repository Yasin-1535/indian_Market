"""Point-in-Time (PIT) Swing Lab backtester & NSE corporate action backward adjuster.

Synchronizes historical NSE corporate actions (splits, bonuses, extraordinary dividends >2%)
and quarterly liquidity/seasoning point-in-time universe snapshots into `data/market_lab.db`
(`lab/storage.py`), backward-adjusts daily OHLCV series, and compares all 23 Swing Lab
strategies (unadjusted vs. PIT + corporate-action adjusted).
"""
import json
import math
import re
import time
import urllib.parse
from datetime import date as Date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from sm import market as M
from . import bars as B
from . import storage as ST
from . import swing as S
from . import swing_pf as P

CORP_URL = "https://www.nseindia.com/api/corporates-corporateActions?index=equities&from_date={frm}&to_date={to}"
SPLIT_RE = re.compile(
    r"(?:split|sub-?division).*?from\s+(?:rs\.?|re\.?)\s*([0-9]+(?:\.[0-9]+)?)\s*/?-?.*?to\s+(?:rs\.?|re\.?)\s*([0-9]+(?:\.[0-9]+)?)",
    re.IGNORECASE,
)
BONUS_RE = re.compile(r"bonus\s+([0-9]+(?:\.[0-9]+)?)\s*:\s*([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)
DIV_RE = re.compile(r"(?:dividend[^0-9]{0,20})(?:rs\.?|re\.?)\s*([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)


def _clean_daily(df):
    if df is None or not len(df):
        return None
    d = df[df["volume"] > 0]
    d = d[~d.index.duplicated(keep="last")].sort_index()
    return d


def _parse_ex_date(raw):
    if not raw or raw == "-":
        return None
    for fmt in ("%d-%b-%Y", "%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(str(raw).strip(), fmt).date().isoformat()
        except ValueError:
            pass
    return None


def _prev_close_before(df, ex_iso):
    if df is None or not len(df):
        return None
    ex_d = Date.fromisoformat(ex_iso)
    dates = np.array([x.date() for x in df.index])
    mask = dates < ex_d
    if not mask.any():
        return None
    return float(df["close"].values[mask][-1])


def parse_corporate_action(row, df_1d=None):
    """Parse one NSE corporate action row into normalized actions (splits, bonuses, dividends >2%)."""
    sym = str(row.get("symbol") or "").strip().upper()
    ex_date = _parse_ex_date(row.get("exDate"))
    subject = re.sub(r"\s+", " ", str(row.get("subject") or "").strip())
    if not sym or not ex_date or not subject:
        return []

    out = []
    m_split = SPLIT_RE.search(subject)
    if m_split:
        old_fv, new_fv = float(m_split.group(1)), float(m_split.group(2))
        if 0 < new_fv < old_fv:
            out.append({
                "symbol": sym,
                "ex_date": ex_date,
                "action_type": "SPLIT",
                "subject": subject,
                "multiplier": round(new_fv / old_fv, 6),
                "cash_amount": 0.0,
                "pct_of_close": 0.0,
            })

    m_bonus = BONUS_RE.search(subject)
    if m_bonus:
        a, b = float(m_bonus.group(1)), float(m_bonus.group(2))
        if a > 0 and b > 0:
            out.append({
                "symbol": sym,
                "ex_date": ex_date,
                "action_type": "BONUS",
                "subject": subject,
                "multiplier": round(b / (a + b), 6),
                "cash_amount": 0.0,
                "pct_of_close": 0.0,
            })

    if "dividend" in subject.lower():
        amounts = [float(x) for x in DIV_RE.findall(subject)]
        cash = sum(amounts)
        if cash > 0 and df_1d is not None:
            prev_c = _prev_close_before(df_1d, ex_date)
            if prev_c and prev_c > cash:
                pct = (cash / prev_c) * 100.0
                if pct > 2.0:
                    out.append({
                        "symbol": sym,
                        "ex_date": ex_date,
                        "action_type": "DIVIDEND",
                        "subject": subject,
                        "multiplier": round((prev_c - cash) / prev_c, 6),
                        "cash_amount": round(cash, 4),
                        "pct_of_close": round(pct, 2),
                    })
    return out


def sync_corporate_actions(log=print):
    """Download NSE corporate actions (2021-12 to today) and persist relevant records in SQLite."""
    ST.init_db()
    syms = {p.stem for p in (B.ROOT / "1d").glob("*.pkl") if p.stem not in S.SKIP}
    bars_cache = {s: _clean_daily(B.load(s, "1d")) for s in syms}

    today = M.now_ist().date()
    windows = [
        ("01-12-2021", "31-12-2023"),
        ("01-01-2024", today.strftime("%d-%m-%Y")),
    ]
    raw_rows = []
    for frm, to in windows:
        try:
            url = CORP_URL.format(frm=urllib.parse.quote(frm), to=urllib.parse.quote(to))
            res = M.nse_get_json(url, timeout=20)
            if isinstance(res, list):
                raw_rows.extend(res)
        except Exception as e:
            log(f"corporate actions fetch ({frm}..{to}): {e}")

    parsed = []
    for row in raw_rows:
        sym = str(row.get("symbol") or "").strip().upper()
        if sym in syms:
            parsed.extend(parse_corporate_action(row, bars_cache.get(sym)))

    n = ST.upsert_corporate_actions(parsed)
    log(f"corporate_actions synced: {n} split/bonus/dividend(>2%) events across {len({r['symbol'] for r in parsed})} symbols")
    return n


def _find_partial_cutoff(dates, o, c, target_mult, max_date):
    """Detect Yahoo's partial split-cutoff artifact (e.g. split back-adjusted only to 2024-01-01)."""
    for idx in range(1, len(dates)):
        if dates[idx] > max_date:
            break
        prev_c = c[idx - 1]
        if prev_c <= 0:
            continue
        ratio = c[idx] / prev_c
        if ratio < 0.80 and abs(ratio - target_mult) / max(target_mult, 1e-6) < 0.25:
            return dates[idx]
    return None


def adjust_ohlcv(sym, df, actions):
    """Backward-adjust OHLCV for splits, bonuses, and extraordinary dividends (>2%).

    Handles both unadjusted ex-date discontinuities and Yahoo partial split-cutoff cliffs
    without double-adjusting series that Yahoo already adjusted continuously.
    """
    d = _clean_daily(df)
    if d is None or not actions:
        return d

    d = d.copy()
    o = d["open"].values.astype(float).copy()
    h = d["high"].values.astype(float).copy()
    l = d["low"].values.astype(float).copy()
    c = d["close"].values.astype(float).copy()
    v = d["volume"].values.astype(float).copy()
    dates = np.array([x.date() for x in d.index])

    # Group same-day splits+bonuses so combined ex-date ratio checks handle stacked events cleanly.
    by_day = {}
    for act in actions:
        by_day.setdefault(act["ex_date"], []).append(act)

    for ex_iso in sorted(by_day.keys(), reverse=True):
        ex_d = Date.fromisoformat(ex_iso)
        day_acts = by_day[ex_iso]
        sb_acts = [a for a in day_acts if a["action_type"] in ("SPLIT", "BONUS")]
        div_acts = [a for a in day_acts if a["action_type"] == "DIVIDEND"]

        if sb_acts:
            mult = 1.0
            for a in sb_acts:
                mult *= float(a["multiplier"])
            if 0 < mult < 0.99:
                pos = np.searchsorted(dates, ex_d)
                cutoff = None
                if 0 < pos < len(dates):
                    prev_c, ex_o = c[pos - 1], o[pos]
                    if prev_c > 0 and ex_o / prev_c < 0.80 and abs((ex_o / prev_c) - mult) / mult < 0.30:
                        cutoff = dates[pos]
                if cutoff is None:
                    cutoff = _find_partial_cutoff(dates, o, c, mult, ex_d)
                if cutoff is not None:
                    mask = dates < cutoff
                    o[mask] *= mult
                    h[mask] *= mult
                    l[mask] *= mult
                    c[mask] *= mult
                    v[mask] /= mult

        for a in div_acts:
            cash = float(a.get("cash_amount") or 0.0)
            if cash <= 0:
                continue
            pos = np.searchsorted(dates, ex_d)
            if 0 < pos < len(dates):
                prev_c, ex_o = c[pos - 1], o[pos]
                if prev_c > cash and (prev_c - ex_o) > 0.25 * cash:
                    mult = (prev_c - cash) / prev_c
                    if 0.50 < mult < 0.985:
                        mask = dates < dates[pos]
                        o[mask] *= mult
                        h[mask] *= mult
                        l[mask] *= mult
                        c[mask] *= mult

    d["open"], d["high"], d["low"], d["close"], d["volume"] = o, h, l, c, v
    return d


def sync_universe_snapshots(log=print):
    """Build quarterly point-in-time universe snapshots into `universe_snapshots`.

    To avoid look-ahead bias from newly listed IPOs and pre-qualification micro-caps,
    at each quarterly rebalance date `q` we require:
      1) >= 252 trading days of history strictly before `q`
      2) Trailing 60-day median daily rupee turnover >= Rs 5 Cr (top 500 by liquidity)
    """
    ST.init_db()
    now_ts = int(time.time())
    syms = sorted(p.stem for p in (B.ROOT / "1d").glob("*.pkl") if p.stem not in S.SKIP)

    daily = {}
    listed_rows = []
    for s in syms:
        d = _clean_daily(B.load(s, "1d"))
        if d is None or len(d) < 10:
            continue
        dates = np.array([x.date() for x in d.index])
        turn = (d["close"].values.astype(float) * d["volume"].values.astype(float)) / 1e7
        daily[s] = (dates, turn)
        listed_rows.append((s, "LISTED_SPAN", dates[0].isoformat(), dates[-1].isoformat(), "yahoo_1d", now_ts))

    ST.replace_universe_snapshots(listed_rows, universe="LISTED_SPAN")

    q_dates = []
    for yr in range(2022, 2027):
        for mo in (1, 4, 7, 10):
            qd = Date(yr, mo, 1)
            if qd <= M.now_ist().date():
                q_dates.append(qd)
    q_dates.append(M.now_ist().date() + timedelta(days=1))

    pit_rows = []
    for idx in range(len(q_dates) - 1):
        q_start, q_end = q_dates[idx], q_dates[idx + 1] - timedelta(days=1)
        candidates = []
        for s, (dates, turn) in daily.items():
            pos = np.searchsorted(dates, q_start, side="left")
            if pos < 252:
                continue
            med_turn = float(np.median(turn[max(0, pos - 60):pos]))
            if med_turn >= 5.0:
                candidates.append((s, med_turn))
        candidates.sort(key=lambda x: -x[1])
        for s, _ in candidates[:500]:
            pit_rows.append((s, "NIFTY500_PIT", q_start.isoformat(), q_end.isoformat(), "pit_liq_252d", now_ts))

    ST.replace_universe_snapshots(pit_rows, universe="NIFTY500_PIT")
    log(f"universe_snapshots synced: {len(listed_rows)} LISTED_SPAN, {len(pit_rows)} quarterly NIFTY500_PIT rows")
    return len(pit_rows)


def _is_active(sym, d_iso, ranges):
    for s0, s1 in ranges.get(sym, ()):
        if s0 <= d_iso <= s1:
            return True
    return False


def _run_symbol_adjusted(sym, df, nifty, pit_ranges=None, start=260):
    if df is None or len(df) < 400:
        return []
    f = S.features(df, nifty)
    bad = np.abs(np.nan_to_num(f["chg"])) > 35
    rows = []
    for name, (fn, kind) in S.STRATS.items():
        sig, stop = fn(f)
        sig = np.asarray(sig, bool)
        sig[:start] = False
        for mode in S.EXITS:
            if kind == "trend" and mode == "mr5":
                continue
            busy = -1
            for i in np.nonzero(sig)[0]:
                ie = i + 1
                if ie >= f["n"] - 1 or ie <= busy or not np.isfinite(stop[i]):
                    continue
                if pit_ranges is not None:
                    d_sig = f["date"][i].isoformat()
                    if not _is_active(sym, d_sig, pit_ranges):
                        continue
                e = f["o"][ie]
                r = e - stop[i]
                if r <= 0 or r / e > 0.25 or bad[max(0, i - 5):ie + 1].any():
                    continue
                j, px = S.follow(f, ie, stop[i], mode)
                if bad[ie:j + 1].any():
                    continue
                busy = j
                g = (px - e) / e
                rows.append((
                    sym, name, mode, f["date"][ie], f["date"][j], j - ie + 1,
                    g * 100, (g - S.COST) * 100, (g - S.COST) * e / r, r / e * 100,
                    bool(f["mkt_up"][i]),
                    float(f["rs63"][i]) if np.isfinite(f["rs63"][i]) else np.nan,
                    float(f["roc126"][i]) if np.isfinite(f["roc126"][i]) else np.nan,
                    float(f["c"][i] * f["vavg"][i] / 1e7) if np.isfinite(f["vavg"][i]) else np.nan,
                ))
    return rows


def _panels_from_frames(frames):
    o_map, c_map = {}, {}
    for sym, d in frames.items():
        if d is None or not len(d):
            continue
        idx = [x.date() for x in d.index]
        o_map[sym] = pd.Series(d["open"].values, index=idx)
        c_map[sym] = pd.Series(d["close"].values, index=idx)
    return pd.DataFrame(o_map).sort_index(), pd.DataFrame(c_map).sort_index()


def _portfolio_stats(trades_df, strat, exit_mode, O, C, mkt, start="2022-11-01"):
    sub = trades_df[(trades_df["strat"] == strat) & (trades_df["exit"] == exit_mode) & trades_df["mkt_up"]]
    if not len(sub):
        return {"trades": 0, "win%": None, "CAGR%": None, "maxDD%": None, "Sharpe": None}
    eq, log_df = P.simulate(sub, O, C, k=10, start=start, mkt=mkt)
    if eq.empty or eq.iloc[0] <= 0:
        return {"trades": int(len(sub)), "win%": None, "CAGR%": None, "maxDD%": None, "Sharpe": None}
    m = P.metrics(eq.copy())
    return {
        "trades": int(len(sub)),
        "pf_trades": int(len(log_df)),
        "win%": round(float((sub["net"] > 0).mean() * 100), 1),
        "CAGR%": m["CAGR%"],
        "maxDD%": m["maxDD%"],
        "Sharpe": m["Sharpe"],
    }


def compare_strategies(sync_db=True, log=print):
    """Run and compare Unadjusted vs. PIT + Corporate-Action Adjusted across all 23 strategies."""
    if sync_db:
        sync_corporate_actions(log=log)
        sync_universe_snapshots(log=log)

    nifty = S.nifty_table()
    mkt = {k: bool(v) for k, v in (nifty["c"] > nifty["sma200"]).items()}
    pit_ranges = ST.get_universe_ranges("NIFTY500_PIT")
    all_actions = ST.get_corporate_actions()
    actions_by_sym = {}
    for act in all_actions:
        actions_by_sym.setdefault(act["symbol"], []).append(act)

    syms = sorted(p.stem for p in (B.ROOT / "1d").glob("*.pkl") if p.stem not in S.SKIP)
    raw_frames = {}
    adj_frames = {}
    for s in syms:
        d = _clean_daily(B.load(s, "1d"))
        if d is not None:
            raw_frames[s] = d
            adj_frames[s] = adjust_ohlcv(s, d, actions_by_sym.get(s, []))

    raw_pkl = B.ROOT.parent / "swing_trades.pkl"
    if raw_pkl.exists():
        unadj_trades = pd.read_pickle(raw_pkl)
    else:
        rows = []
        for s, d in raw_frames.items():
            rows.extend(_run_symbol_adjusted(s, d, nifty, pit_ranges=None))
        unadj_trades = pd.DataFrame(rows, columns=S.COLS)

    pit_rows = []
    for s, d in adj_frames.items():
        pit_rows.extend(_run_symbol_adjusted(s, d, nifty, pit_ranges=pit_ranges))
    pit_trades = pd.DataFrame(pit_rows, columns=S.COLS)

    O_raw, C_raw = _panels_from_frames(raw_frames)
    O_adj, C_adj = _panels_from_frames(adj_frames)

    comparison = []
    for strat in S.STRATS:
        exit_mode = "rr3_40" if strat == "VCP tightening break" else "trail3"
        u_stats = _portfolio_stats(unadj_trades, strat, exit_mode, O_raw, C_raw, mkt)
        p_stats = _portfolio_stats(pit_trades, strat, exit_mode, O_adj, C_adj, mkt)
        cagr_diff = (
            round(p_stats["CAGR%"] - u_stats["CAGR%"], 1)
            if p_stats["CAGR%"] is not None and u_stats["CAGR%"] is not None
            else None
        )
        dd_diff = (
            round(p_stats["maxDD%"] - u_stats["maxDD%"], 1)
            if p_stats["maxDD%"] is not None and u_stats["maxDD%"] is not None
            else None
        )
        comparison.append({
            "strategy": strat,
            "exit": exit_mode,
            "unadjusted": u_stats,
            "pit_adjusted": p_stats,
            "cagr_delta": cagr_diff,
            "maxdd_delta": dd_diff,
        })

    out = {
        "generated_at": M.now_ist().isoformat(timespec="seconds"),
        "corporate_actions_count": len(all_actions),
        "pit_universe_symbols": len(pit_ranges),
        "unadjusted_total_trades": int(len(unadj_trades)),
        "pit_total_trades": int(len(pit_trades)),
        "strategies": comparison,
    }
    out_path = M.DATA / "pit_comparison.json"
    out_path.write_text(json.dumps(out, indent=2))
    pit_trades.to_pickle(M.DATA / "swing_trades_pit.pkl")
    log(f"saved PIT comparison across {len(comparison)} strategies to {out_path}")
    return out


if __name__ == "__main__":
    t0 = time.time()
    res = compare_strategies(sync_db=True)
    print(f"Done in {round(time.time() - t0, 1)}s | CA={res['corporate_actions_count']} | PIT syms={res['pit_universe_symbols']}")
    print(f"{'Strategy':28} | {'Exit':6} | {'Unadj CAGR':10} | {'PIT CAGR':8} | {'Unadj DD':8} | {'PIT DD':8} | {'Unadj N':7} | {'PIT N':7}")
    print("-" * 105)
    for r in res["strategies"]:
        u, p = r["unadjusted"], r["pit_adjusted"]
        print(f"{r['strategy']:28} | {r['exit']:6} | {str(u['CAGR%'])+'%':>10} | {str(p['CAGR%'])+'%':>8} | {str(u['maxDD%'])+'%':>8} | {str(p['maxDD%'])+'%':>8} | {u['trades']:7} | {p['trades']:7}")
