"""Scheduled IST pre-close (3:15 PM) & EOD (3:35 PM) Swing Lab scanner and alert dispatchers."""
import json
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

from lab import angel as AN
from lab import broker_exec as BX
from lab import journal as J
from lab import storage as ST
from lab import swing_live as SW
from sm import market as SM_M
from sm import smartapi_ws as WS
from sx import live as SX_L

ROOT = Path(__file__).resolve().parent.parent
BRIDGE_SCRIPT = ROOT / "marketing_bridge" / "send_alert.js"
SMART_SHOT = ROOT / "marketing_bridge" / "output" / "smart_money.png"


def _live_volume(sym):
    if WS.is_connected():
        wt = WS.get_tick(sym)
        if wt and wt.get("volume"):
            return float(wt["volume"])
    try:
        if AN.STATUS.get("state") == "live":
            hub = AN.HUB.get(sym)
            if hub and hub.get("vol"):
                return float(hub["vol"])
    except Exception:
        pass
    st = SX_L.S["stocks"].get(sym) or {}
    if st.get("volume"):
        return float(st["volume"])
    return 0.0


def scan_preclose_315():
    """Find Swing Lab VCP setups within 0.5% of trigger price with projected EOD relative volume >= 1.3x."""
    live = SW.STATE.get("live")
    if live is None:
        live = SW.scan()
    if not live:
        return []

    elapsed_min = max(15, min(375, SM_M.minute_now() or 360))
    elapsed_frac = elapsed_min / 375.0
    hits = []
    for item in live.get("forming") or []:
        sym = item["sym"]
        trigger = float(item.get("trigger") or 0)
        stop = float(item.get("stop") or 0)
        target = float(item.get("target") or 0)
        vol_need = float(item.get("vol_need") or 0)
        if trigger <= 0 or stop <= 0:
            continue

        ltp, _ = J.live_ltp(sym)
        px = float(ltp) if ltp is not None else float(item.get("close") or 0)
        if px <= 0:
            continue

        dist_to_trig_pct = ((trigger - px) / trigger) * 100.0
        # Within 0.5% below trigger OR already breaking above trigger during pre-close session
        within_band = -5.0 <= dist_to_trig_pct <= 0.5

        today_vol = _live_volume(sym)
        vavg50 = (vol_need / 1.3) if vol_need > 0 else 0.0
        proj_eod_vol = today_vol / elapsed_frac if today_vol > 0 else 0.0
        rel_vol = round(proj_eod_vol / vavg50, 2) if vavg50 > 0 and proj_eod_vol > 0 else 0.0

        if within_band and rel_vol >= 1.3:
            sizing = BX.calculate_sizing(trigger, stop, target)
            hits.append({
                "symbol": sym,
                "strategy": SW.CAND["strat"],
                "ltp": round(px, 2),
                "trigger": round(trigger, 2),
                "dist_pct": round(dist_to_trig_pct, 2),
                "rel_vol": rel_vol,
                "rs63": item.get("rs63"),
                **sizing,
            })
    return sorted(hits, key=lambda x: (-x["rel_vol"], x["dist_pct"]))


def scan_eod_335(force_rescan=True):
    """Find confirmed EOD breakout triggers after the 15:30 IST close."""
    live = SW.scan() if force_rescan else (SW.STATE.get("live") or SW.scan())
    if not live:
        return []

    seen = set()
    hits = []
    for sig in live.get("signals") or []:
        sym = sig["sym"]
        seen.add(sym)
        entry = float(sig.get("p_in") or 0)
        stop = float(sig.get("stop") or 0)
        target = float(sig.get("target") or 0)
        if entry <= 0 or stop <= 0:
            continue
        sizing = BX.calculate_sizing(entry, stop, target)
        hits.append({
            "symbol": sym,
            "strategy": SW.CAND["strat"],
            "ltp": round(entry, 2),
            "trigger": round(entry, 2),
            "dist_pct": 0.0,
            "rel_vol": 1.3,
            "rs63": sig.get("rs63"),
            **sizing,
        })

    # Catch intraday breakouts closed above trigger on >=1.3x volume before Yahoo 1d updates
    for item in live.get("forming") or []:
        sym = item["sym"]
        if sym in seen:
            continue
        trigger = float(item.get("trigger") or 0)
        stop = float(item.get("stop") or 0)
        target = float(item.get("target") or 0)
        vol_need = float(item.get("vol_need") or 0)
        ltp, _ = J.live_ltp(sym)
        today_vol = _live_volume(sym)
        vavg50 = (vol_need / 1.3) if vol_need > 0 else 0.0
        rel_vol = round(today_vol / vavg50, 2) if vavg50 > 0 and today_vol > 0 else 0.0
        if ltp and ltp > trigger and rel_vol >= 1.3 and stop > 0:
            sizing = BX.calculate_sizing(float(ltp), stop, target)
            hits.append({
                "symbol": sym,
                "strategy": SW.CAND["strat"],
                "ltp": round(float(ltp), 2),
                "trigger": round(trigger, 2),
                "dist_pct": round(((trigger - float(ltp)) / trigger) * 100.0, 2),
                "rel_vol": rel_vol,
                "rs63": item.get("rs63"),
                **sizing,
            })

    return hits


def format_alert_message(scan_type, items, cfg=None):
    """Render concise operator alert message containing qty, entry, SL, 3R target, and rupee risk."""
    cfg = cfg or AN.trading_settings(redact=True)
    now_str = SM_M.now_ist().strftime("%d %b %Y %H:%M IST")
    titles = {
        "PRE_CLOSE_315": "Swing Lab 3:15 PM Pre-Close Alert (<=0.5% to trigger, >=1.3x Vol)",
        "EOD_335": "Swing Lab 3:35 PM Confirmed EOD Triggers",
        "TEST": "Swing Lab Test Alert (Pipeline & Sizing Verification)",
    }
    lines = [
        f"*{titles.get(scan_type, scan_type)}*",
        f"Time: {now_str} | Capital: Rs {int(cfg['capital_base']):,} | Slice: {cfg['allocation_pct']}%",
        "",
    ]
    for it in items:
        lines.append(
            f"- {it['symbol']} ({it['strategy']}): Qty {it['qty']} | Entry Rs {it['entry']} | "
            f"SL Rs {it['sl']} | 3R Target Rs {it['target_3r']} | Risk Rs {it['risk_rs']} "
            f"(Exp Rs {it['exposure']:,})"
        )
    if not items:
        lines.append("No qualifying Swing Lab triggers matched in this scan.")
    return "\n".join(lines)


def _dispatch_telegram(text, cfg, image_path=None):
    token = cfg.get("telegram_bot_token") or ""
    chat_id = cfg.get("telegram_chat_id") or ""
    if not token or not chat_id:
        return {"channel": "telegram", "sent": False, "reason": "telegram_bot_token / telegram_chat_id not configured"}
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    body = json.dumps({"chat_id": chat_id, "text": text}).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        resp = json.loads(urllib.request.urlopen(req, timeout=12).read().decode())
        return {"channel": "telegram", "sent": bool(resp.get("ok")), "message_id": (resp.get("result") or {}).get("message_id")}
    except Exception as e:
        return {"channel": "telegram", "sent": False, "reason": str(e)[:160]}


def _dispatch_webhook_direct(text, items, scan_type, cfg, image_path=None):
    url = cfg.get("webhook_url") or ""
    if not url:
        return {"channel": "webhook", "sent": False, "reason": "webhook_url not configured"}
    import base64
    attachments = []
    if image_path and Path(image_path).exists():
        attachments.append({
            "filename": Path(image_path).name,
            "mimeType": "image/png",
            "base64": base64.b64encode(Path(image_path).read_bytes()).decode("ascii"),
        })
    payload = {
        "source": "market-lab-alerts",
        "scan_type": scan_type,
        "summaryText": text,
        "items": items,
        "attachments": attachments,
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, default=str).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=12) as res:
            return {"channel": "webhook", "sent": 200 <= res.status < 300, "status": res.status}
    except Exception as e:
        return {"channel": "webhook", "sent": False, "reason": str(e)[:160]}


def _dispatch_whatsapp_bridge(text, items, scan_type, cfg, image_path=None):
    target = cfg.get("whatsapp_target") or ""
    if not target:
        return {"channel": "whatsapp", "sent": False, "reason": "whatsapp_target not configured"}
    if not BRIDGE_SCRIPT.exists():
        return {"channel": "whatsapp", "sent": False, "reason": "marketing_bridge/send_alert.js missing"}
    payload = {
        "scanType": scan_type,
        "text": text,
        "items": items,
        "whatsappTarget": target,
        "imagePath": str(image_path) if image_path else "",
    }
    try:
        proc = subprocess.run(
            ["node", str(BRIDGE_SCRIPT)],
            input=json.dumps(payload, default=str),
            text=True,
            capture_output=True,
            cwd=str(BRIDGE_SCRIPT.parent),
            timeout=45,
        )
        out = (proc.stdout or "").strip().splitlines()
        if out:
            parsed = json.loads(out[-1])
            for r in parsed.get("results") or []:
                if r.get("channel") == "whatsapp":
                    return r
        return {"channel": "whatsapp", "sent": proc.returncode == 0, "reason": (proc.stderr or "")[:140]}
    except Exception as e:
        return {"channel": "whatsapp", "sent": False, "reason": str(e)[:160]}


def dispatch_alert(scan_type, items, cfg=None, log=print):
    """Deliver formatted alert across configured Telegram, Webhook, and WhatsApp Bridge channels."""
    cfg = cfg or AN.trading_settings(redact=False)
    text = format_alert_message(scan_type, items, cfg=cfg)
    img = SMART_SHOT if SMART_SHOT.exists() else None
    deliveries = [
        _dispatch_telegram(text, cfg, image_path=img),
        _dispatch_webhook_direct(text, items, scan_type, cfg, image_path=img),
        _dispatch_whatsapp_bridge(text, items, scan_type, cfg, image_path=img),
    ]
    log(f"[alerts:{scan_type}] {text}")
    return text, deliveries


def send_test_alert(log=print):
    """Build and dispatch an immediate test alert using live radar setups (or representative fallback)."""
    cfg = AN.trading_settings(redact=False)
    live = SW.STATE.get("live") or {}
    raw = (live.get("signals") or [])[:2] or (live.get("forming") or [])[:2]
    items = []
    for r in raw:
        entry = float(r.get("trigger") or r.get("p_in") or 0)
        stop = float(r.get("stop") or 0)
        target = float(r.get("target") or 0)
        if entry > 0 and stop > 0:
            sizing = BX.calculate_sizing(entry, stop, target)
            items.append({"symbol": r["sym"], "strategy": SW.CAND["strat"], **sizing})

    if not items:
        sizing = BX.calculate_sizing(2950.0, 2810.0, None)
        items.append({"symbol": "RELIANCE", "strategy": SW.CAND["strat"], **sizing})

    text, deliveries = dispatch_alert("TEST", items, cfg=cfg, log=log)
    today_iso = SM_M.now_ist().date().isoformat()
    for it in items:
        ST.log_alert(
            today_iso,
            f"TEST_{int(time.time())}",
            it["symbol"],
            it["strategy"],
            payload=it,
            channels=deliveries,
        )
    return {
        "ok": True,
        "scan_type": "TEST",
        "capital_base": cfg["capital_base"],
        "allocation_pct": cfg["allocation_pct"],
        "items": items,
        "formatted_text": text,
        "deliveries": deliveries,
    }


def run_scheduled_scan(scan_type, log=print):
    """Execute one scan type (`PRE_CLOSE_315` or `EOD_335`), deduplicating via `alert_logs`."""
    today_iso = SM_M.now_ist().date().isoformat()
    raw_items = scan_preclose_315() if scan_type == "PRE_CLOSE_315" else scan_eod_335()
    fresh = [
        it for it in raw_items
        if not ST.has_alert_sent(today_iso, scan_type, it["symbol"], it["strategy"])
    ]
    if not fresh:
        return {"scan_type": scan_type, "sent": 0, "skipped_dups": len(raw_items)}

    cfg = AN.trading_settings(redact=False)
    text, deliveries = dispatch_alert(scan_type, fresh, cfg=cfg, log=log)
    for it in fresh:
        ST.log_alert(today_iso, scan_type, it["symbol"], it["strategy"], payload=it, channels=deliveries)
    return {"scan_type": scan_type, "sent": len(fresh), "deliveries": deliveries, "formatted_text": text}


def run(log=print):
    """Background IST scheduler loop: triggers 3:15 PM Pre-Close and 3:35 PM Confirmed EOD scans Mon-Fri."""
    ST.init_db()
    hol = SM_M.holidays()
    ran = set()
    while True:
        try:
            now = SM_M.now_ist()
            d = now.date()
            if SM_M.is_trading_day(d, hol):
                hm = now.hour * 60 + now.minute
                if 915 <= hm < 930 and (d, "PRE_CLOSE_315") not in ran:
                    ran.add((d, "PRE_CLOSE_315"))
                    res = run_scheduled_scan("PRE_CLOSE_315", log=log)
                    log(f"alert scheduler 15:15 IST -> sent={res['sent']}")
                elif 935 <= hm < 960 and (d, "EOD_335") not in ran:
                    ran.add((d, "EOD_335"))
                    res = run_scheduled_scan("EOD_335", log=log)
                    log(f"alert scheduler 15:35 IST -> sent={res['sent']}")
        except Exception as e:
            log(f"alert scheduler error: {e}")
        time.sleep(20)
