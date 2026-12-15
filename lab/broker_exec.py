"""One-click CNC delivery order & GTT rule staging (PAPER local SQLite or Angel One SmartAPI)."""
import json
import urllib.error
import urllib.request

from lab import angel as AN
from lab import journal as J
from lab import storage as ST

ORDER_URL = "https://apiconnect.angelone.in/rest/secure/angelbroking/order/v1/placeOrder"
GTT_CREATE_URL = "https://apiconnect.angelone.in/rest/secure/angelbroking/gtt/v1/createRule"


def calculate_sizing(entry, sl=None, target_3r=None):
    """Compute position size, capital exposure, rupee risk, and delivery charges from data/settings.json."""
    cfg = AN.trading_settings(redact=True)
    cap = float(cfg["capital_base"])
    alloc_pct = float(cfg["allocation_pct"])
    budget = cap * (alloc_pct / 100.0)
    entry_px = max(0.01, float(entry))
    raw_qty = int(budget // entry_px)
    qty = max(1, raw_qty)
    sl_px = float(sl) if sl is not None and float(sl) > 0 else round(entry_px * 0.94, 2)
    risk_ps = max(0.0, entry_px - sl_px)
    tgt_px = float(target_3r) if target_3r is not None and float(target_3r) > 0 else round(entry_px + 3.0 * risk_ps, 2)
    exposure = round(qty * entry_px, 2)
    charges = J.delivery_charges(exposure, exposure)
    return {
        "capital_base": cap,
        "allocation_pct": alloc_pct,
        "budget": round(budget, 2),
        "qty": qty,
        "oversized": raw_qty < 1,
        "entry": round(entry_px, 2),
        "sl": round(sl_px, 2),
        "target_3r": round(tgt_px, 2),
        "exposure": exposure,
        "risk_rs": round(risk_ps * qty, 2),
        "risk_pct_capital": round((risk_ps * qty / cap) * 100.0, 2) if cap > 0 else 0.0,
        "charges": charges,
    }


def _smartapi_headers(jwt_token, api_key):
    return {
        "Authorization": f"Bearer {jwt_token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-UserType": "USER",
        "X-SourceID": "WEB",
        "X-ClientLocalIP": "127.0.0.1",
        "X-ClientPublicIP": "127.0.0.1",
        "X-MACAddress": "00:00:00:00:00:00",
        "X-PrivateKey": api_key,
    }


def _smartapi_post(url, body, headers, action_label):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers=headers, method="POST")
    try:
        resp = json.loads(urllib.request.urlopen(req, timeout=20).read().decode())
    except urllib.error.HTTPError as e:
        err_txt = e.read().decode(errors="ignore")[:180]
        raise RuntimeError(f"SmartAPI {action_label} HTTP {e.code}: {err_txt or e.reason}")
    except Exception as e:
        raise RuntimeError(f"SmartAPI {action_label} failed: {str(e)[:140]}")
    if not resp.get("status"):
        msg = resp.get("message") or resp.get("errorcode") or "rejected by broker"
        raise RuntimeError(f"SmartAPI {action_label} rejected: {msg}")
    return resp.get("data") or {}


def _stage_angel_orders(symbol, token, qty, entry, sl, target_3r):
    """Authenticate with SmartAPI and place a CNC DELIVERY limit entry plus SL & 3R GTT rules."""
    keys = AN._keys()
    if not all(keys.values()):
        raise ValueError(
            "Angel One SmartAPI credentials are not configured in data/settings.json. "
            "Add your keys in Live prices first or choose PAPER mode."
        )
    if not token:
        raise ValueError(f"Unable to resolve Angel One NSE-EQ symbol token for {symbol}.")

    session = AN._login(keys)
    headers = _smartapi_headers(session["jwtToken"], keys["api_key"])
    tsym = f"{symbol}-EQ"

    order_payload = {
        "variety": "NORMAL",
        "tradingsymbol": tsym,
        "symboltoken": str(token),
        "transactiontype": "BUY",
        "exchange": "NSE",
        "ordertype": "LIMIT",
        "producttype": "DELIVERY",
        "duration": "DAY",
        "price": f"{entry:.2f}",
        "squareoff": "0",
        "stoploss": "0",
        "quantity": str(qty),
    }
    order_data = _smartapi_post(ORDER_URL, order_payload, headers, "placeOrder")
    order_id = str(order_data.get("orderid") or order_data.get("uniqueorderid") or "")

    gtt_ids = []
    sl_payload = {
        "tradingsymbol": tsym,
        "symboltoken": str(token),
        "exchange": "NSE",
        "transactiontype": "SELL",
        "producttype": "DELIVERY",
        "price": round(max(0.05, sl * 0.995), 2),
        "qty": int(qty),
        "triggerprice": round(sl, 2),
        "disclosedqty": int(qty),
        "timeperiod": 90,
    }
    sl_data = _smartapi_post(GTT_CREATE_URL, sl_payload, headers, "gttCreateRule(SL)")
    if sl_data.get("id") is not None:
        gtt_ids.append(f"SL:{sl_data['id']}")

    if target_3r and target_3r > entry:
        tgt_payload = {
            "tradingsymbol": tsym,
            "symboltoken": str(token),
            "exchange": "NSE",
            "transactiontype": "SELL",
            "producttype": "DELIVERY",
            "price": round(target_3r, 2),
            "qty": int(qty),
            "triggerprice": round(target_3r, 2),
            "disclosedqty": int(qty),
            "timeperiod": 90,
        }
        tgt_data = _smartapi_post(GTT_CREATE_URL, tgt_payload, headers, "gttCreateRule(3R)")
        if tgt_data.get("id") is not None:
            gtt_ids.append(f"3R:{tgt_data['id']}")

    return order_id, ",".join(gtt_ids)


def stage_order(payload):
    """Validate and stage either a PAPER open position or a LIVE_GTT SmartAPI order + GTT legs."""
    symbol = str(payload.get("symbol") or "").upper().strip()
    if not symbol:
        raise ValueError("symbol is required")

    mode = str(payload.get("mode") or "PAPER").upper().strip()
    if mode not in ("PAPER", "LIVE_GTT"):
        raise ValueError("mode must be PAPER or LIVE_GTT")

    strategy = str(payload.get("strategy") or "VCP tightening break").strip()
    entry = float(payload.get("entry") or 0)
    sl = float(payload.get("sl") or 0)
    if entry <= 0 or sl <= 0:
        raise ValueError("entry and sl must be positive prices")
    if sl >= entry:
        raise ValueError("For CNC delivery long trades, initial SL must be strictly below entry")

    target_3r = float(payload.get("target_3r") or (entry + 3.0 * (entry - sl)))
    if target_3r <= entry:
        raise ValueError("target_3r must be strictly above entry")

    raw_qty = payload.get("qty")
    sizing = calculate_sizing(entry, sl, target_3r)
    qty = int(raw_qty) if raw_qty not in (None, "", 0) else sizing["qty"]
    if qty <= 0:
        raise ValueError("qty must be >= 1")

    token = str(payload.get("token") or "").strip() or AN.resolve_token(symbol, fetch_if_missing=(mode == "LIVE_GTT"))
    charges = J.delivery_charges(qty * entry, qty * entry)

    if mode == "PAPER":
        created = ST.insert_trade({
            "symbol": symbol,
            "token": token,
            "strategy": strategy,
            "mode": "PAPER",
            "status": "OPEN",
            "qty": qty,
            "planned_entry": round(entry, 2),
            "actual_fill": round(entry, 2),
            "slippage": 0.0,
            "initial_sl": round(sl, 2),
            "trailing_sl": round(sl, 2),
            "target_3r": round(target_3r, 2),
            "broker_order_id": "",
            "gtt_rule_id": "",
            "charges_est": charges["total"],
        })
        return {"ok": True, "mode": "PAPER", "trade": J.enrich_trade(created), "charges": charges}

    broker_order_id, gtt_rule_id = _stage_angel_orders(symbol, token, qty, entry, sl, target_3r)
    created = ST.insert_trade({
        "symbol": symbol,
        "token": token,
        "strategy": strategy,
        "mode": "LIVE_GTT",
        "status": "STAGED",
        "qty": qty,
        "planned_entry": round(entry, 2),
        "actual_fill": None,
        "slippage": 0.0,
        "initial_sl": round(sl, 2),
        "trailing_sl": round(sl, 2),
        "target_3r": round(target_3r, 2),
        "broker_order_id": broker_order_id,
        "gtt_rule_id": gtt_rule_id,
        "charges_est": charges["total"],
    })
    return {
        "ok": True,
        "mode": "LIVE_GTT",
        "trade": J.enrich_trade(created),
        "charges": charges,
        "broker_order_id": broker_order_id,
        "gtt_rule_id": gtt_rule_id,
    }
