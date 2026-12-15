"""Active Portfolio & Slippage Journal plus Indian equity delivery transaction cost calculator."""
import time

from lab import angel as AN
from lab import bars as B
from lab import storage as ST
from sm import feed as SM_F
from sm import smartapi_ws as WS
from sx import live as SX_L


def delivery_charges(buy_value, sell_value=None, brokerage_total=0.0):
    """Compute Indian equity CNC delivery round-trip statutory & exchange charges (in INR).

    Rates applied:
      - STT: 0.1% on both buy and sell value
      - NSE transaction charges: 0.00297% on turnover (buy + sell)
      - SEBI turnover fee: 0.0001% (Rs 10 / crore) on turnover (buy + sell)
      - Stamp duty: 0.015% on buy value only
      - GST: 18% on (brokerage + NSE txn + SEBI fee)
    """
    buy_v = max(0.0, float(buy_value or 0.0))
    sell_v = max(0.0, float(buy_v if sell_value is None else sell_value))
    turnover = buy_v + sell_v
    brok = max(0.0, float(brokerage_total or 0.0))

    stt = 0.001 * turnover
    nse_txn = 0.0000297 * turnover
    sebi = 0.000001 * turnover
    stamp_duty = 0.00015 * buy_v
    gst = 0.18 * (brok + nse_txn + sebi)
    total = stt + nse_txn + sebi + stamp_duty + brok + gst
    return {
        "stt": round(stt, 2),
        "nse_txn": round(nse_txn, 2),
        "sebi": round(sebi, 2),
        "stamp_duty": round(stamp_duty, 2),
        "gst": round(gst, 2),
        "brokerage": round(brok, 2),
        "total": round(total, 2),
    }


def live_ltp(symbol):
    """Resolve current price from WebSocket cache -> sm/feed -> sx/live -> latest daily close."""
    sym = str(symbol or "").upper().strip()
    if not sym:
        return None, "none"

    if WS.is_connected():
        wt = WS.get_tick(sym)
        if wt and wt.get("ltp"):
            return float(wt["ltp"]), "ws"

    try:
        if AN.STATUS.get("state") == "live":
            hub = AN.HUB.get(sym)
            if hub and hub.get("ltp"):
                return float(hub["ltp"]), "angel_hub"
    except Exception:
        pass

    st = SM_F.latest_stock(sym)
    if st and st.get("ltp"):
        return float(st["ltp"]), st.get("src") or "sm_feed"

    sx_p = SX_L.price(sym)
    if sx_p and sx_p.get("ltp"):
        return float(sx_p["ltp"]), "sx_live"

    try:
        df = B.load(sym, "1d")
        if df is not None and len(df):
            return float(df["close"].iloc[-1]), "daily_close"
    except Exception:
        pass

    return None, "unavailable"


def enrich_trade(row):
    """Attach live price, slippage, Indian delivery charges breakdown, and unrealized P&L to a trade row."""
    t = dict(row)
    qty = int(t["qty"])
    planned = float(t["planned_entry"])
    fill = float(t["actual_fill"]) if t.get("actual_fill") is not None else planned
    slip_per_share = round(fill - planned, 4)
    slip_total = round(slip_per_share * qty, 2)
    initial_sl = float(t["initial_sl"])
    trailing_sl = float(t["trailing_sl"])
    risk_per_share = max(0.01, fill - initial_sl)

    ltp, src = live_ltp(t["symbol"])
    mark = float(ltp) if ltp is not None else fill
    buy_val = qty * fill
    sell_val = qty * mark
    charges = delivery_charges(buy_val, sell_val)

    is_closed = t["status"] == "CLOSED"
    gross_unrealized = round((mark - fill) * qty, 2) if not is_closed else 0.0
    net_unrealized = round(gross_unrealized - charges["total"], 2) if not is_closed else 0.0
    unrealized_pct = round((net_unrealized / buy_val) * 100.0, 2) if (not is_closed and buy_val > 0) else 0.0
    live_r = round(((mark - fill) - (charges["total"] / max(1, qty))) / risk_per_share, 2) if not is_closed else None

    return {
        **t,
        "fill_price": round(fill, 2),
        "slippage": slip_per_share,
        "slippage_rs": slip_total,
        "ltp": round(mark, 2) if ltp is not None else None,
        "price_source": src,
        "invested": round(buy_val, 2),
        "charges_est": float(t["charges_est"]) if (is_closed and t.get("charges_est")) else charges["total"],
        "charges_breakdown": charges,
        "gross_unrealized": gross_unrealized,
        "unrealized_pnl": net_unrealized,
        "unrealized_pct": unrealized_pct,
        "live_r": live_r,
        "risk_rs": round(max(0.0, fill - trailing_sl) * qty, 2),
    }


def list_journal(status=None):
    """Return enriched active/closed journal trades and portfolio P&L summary."""
    rows = [enrich_trade(r) for r in ST.list_trades(status=status)]
    active = [r for r in rows if r["status"] in ("OPEN", "STAGED")]
    closed = [r for r in rows if r["status"] == "CLOSED"]
    return {
        "trades": rows,
        "summary": {
            "open_count": sum(1 for r in rows if r["status"] == "OPEN"),
            "staged_count": sum(1 for r in rows if r["status"] == "STAGED"),
            "closed_count": len(closed),
            "total_invested": round(sum(r["invested"] for r in active), 2),
            "unrealized_pnl": round(sum(r["unrealized_pnl"] for r in active), 2),
            "realized_pnl": round(sum(float(r.get("realized_pnl") or 0.0) for r in closed), 2),
            "total_charges": round(sum(float(r.get("charges_est") or 0.0) for r in rows), 2),
        },
    }


def patch_trade(trade_id, payload):
    """Update `actual_fill`, `trailing_sl`, `target_3r`, or close an open trade at an exit price."""
    cur = ST.get_trade(trade_id)
    if cur is None:
        raise LookupError(f"Trade #{trade_id} not found")

    updates = {}
    planned = float(cur["planned_entry"])
    qty = int(cur["qty"])
    fill = float(cur["actual_fill"]) if cur.get("actual_fill") is not None else planned

    if "actual_fill" in payload and payload["actual_fill"] is not None:
        new_fill = float(payload["actual_fill"])
        if new_fill <= 0:
            raise ValueError("actual_fill must be > 0")
        fill = new_fill
        updates["actual_fill"] = round(new_fill, 2)
        updates["slippage"] = round(new_fill - planned, 4)
        ltp, _ = live_ltp(cur["symbol"])
        updates["charges_est"] = delivery_charges(qty * fill, qty * (ltp or fill))["total"]
        if cur["status"] == "STAGED":
            updates["status"] = "OPEN"

    if "trailing_sl" in payload and payload["trailing_sl"] is not None:
        new_sl = float(payload["trailing_sl"])
        if new_sl <= 0:
            raise ValueError("trailing_sl must be > 0")
        updates["trailing_sl"] = round(new_sl, 2)

    if "target_3r" in payload and payload["target_3r"] is not None:
        new_tgt = float(payload["target_3r"])
        if new_tgt <= 0:
            raise ValueError("target_3r must be > 0")
        updates["target_3r"] = round(new_tgt, 2)

    closing = str(payload.get("status") or "").upper() == "CLOSED" or payload.get("exit_price") is not None
    if closing:
        if payload.get("exit_price") is not None:
            exit_px = float(payload["exit_price"])
        else:
            ltp, _ = live_ltp(cur["symbol"])
            exit_px = float(ltp) if ltp is not None else fill
        if exit_px <= 0:
            raise ValueError("exit_price must be > 0")
        chg = delivery_charges(qty * fill, qty * exit_px)
        updates["status"] = "CLOSED"
        updates["charges_est"] = chg["total"]
        updates["realized_pnl"] = round((exit_px - fill) * qty - chg["total"], 2)
        updates["closed_at"] = int(time.time())
    elif "status" in payload and payload["status"] in ("STAGED", "OPEN", "CLOSED"):
        updates["status"] = str(payload["status"]).upper()

    updated = ST.update_trade(trade_id, updates)
    return enrich_trade(updated)


def remove_trade(trade_id):
    """Delete a trade from `trades`. Raises LookupError if absent."""
    if not ST.delete_trade(trade_id):
        raise LookupError(f"Trade #{trade_id} not found")
    return True
