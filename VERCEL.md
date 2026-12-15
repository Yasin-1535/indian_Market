# Deploying Market Lab on Vercel

This repository is pre-configured for Vercel Python serverless deployment alongside local desktop execution (`run.bat` / `run.sh`).

## Included Deployment Files

- `vercel.json` — Uses `@vercel/python` on `app.py`, includes `web/**` and `seed/**`, routes all paths (`/(.*)`) to `/app.py`, and excludes heavy local `.pkl` / `.db` caches, `.venv/`, `data/`, `docs/`, and `marketing_bridge/`.
- `.vercelignore` — Keeps Vercel uploads slim by excluding `data/`, `.venv/`, `docs/`, and `marketing_bridge/`.
- `app.py` — Exports `handler` (`BaseHTTPRequestHandler`), serves `web/index.html` on `/` and `/web/*` relative to `BASE_DIR = Path(__file__).resolve().parent`, handles serverless warm-up cleanly when `VERCEL=1`, and routes all APIs.
- `lab/storage.py` & `lab/angel.py` & `sm/market.py` — Automatically direct SQLite (`market_lab.db`), `settings.json`, and runtime caches to `/tmp/marketlab_data` when `VERCEL` is set.
- `seed/` — Lightweight (`~320 KB`) Nifty 500 classification, holiday, Swing Lab research summary, and PIT comparison JSON snapshots copied to `/tmp/marketlab_data` on cold start.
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
