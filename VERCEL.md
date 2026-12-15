# Deploying Market Lab on Vercel

This repository is pre-configured for Vercel Python serverless deployment alongside local desktop execution (`run.bat` / `run.sh`).

## Included Deployment Files

- `vercel.json` — Routes all HTML and `/api/*` paths to the Python serverless handler (`/api/index.py`) and excludes local `.pkl` / `.db` / `marketing_bridge` / `.venv` artifacts from the function bundle.
- `.vercelignore` — Keeps Vercel uploads slim by excluding `data/`, `.venv/`, `docs/`, and `marketing_bridge/`.
- `api/index.py` — Serverless entrypoint extending `app.Handler` with cold-start warm-up, writable `/tmp/marketlab_data` storage, seeded JSON fallback, and clean serverless SSE handling.
- `seed/` — Lightweight (`~320 KB`) Nifty 500 classification, holiday, Swing Lab research summary, and PIT comparison JSON snapshots used on cold start.
- `requirements.txt` — Minimal Python runtime dependencies (`numpy`, `pandas`, `tzdata`, `websocket-client`).

## Quick Deploy Steps (GitHub -> Vercel)

1. Go to [vercel.com/new](https://vercel.com/new) and import `Yasin-1535/indian_Market`.
2. Leave **Framework Preset** as **Other** and **Root Directory** as `./`.
3. Optionally configure **Environment Variables** in Vercel Project Settings:
   - `CAPITAL_BASE` (default `100000`) & `ALLOCATION_PCT` (default `10`)
   - `ANGEL_API_KEY`, `ANGEL_CLIENT_CODE`, `ANGEL_MPIN`, `ANGEL_TOTP_SECRET` (optional: enables `LIVE_GTT` CNC order + GTT staging via SmartAPI REST)
   - `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `WEBHOOK_URL`, `WHATSAPP_TARGET` (optional: alert dispatch targets)
   - `CRON_SECRET` (optional bearer secret protecting `/api/cron/alerts?scan=preclose|eod`)
4. Click **Deploy**.

## Serverless Runtime Notes

- **Ephemeral `/tmp` Storage:** Vercel serverless functions have a read-only filesystem outside `/tmp`. SQLite (`market_lab.db`), settings overrides, and daily caches run in `/tmp/marketlab_data` on Vercel (ephemeral across cold starts). For persistent multi-day SmartAPI WebSocket tick storage, 3:15/3:35 PM IST background daemons, and Playwright WhatsApp automation, run locally with `run.bat` / `run.sh`.
- **Optional Scheduled Alerts Endpoint:** Trigger `GET /api/cron/alerts?scan=preclose` (at `3:15 PM IST`) and `GET /api/cron/alerts?scan=eod` (at `3:35 PM IST`) from an external cron service or Vercel Cron (`Authorization: Bearer <CRON_SECRET>`).
