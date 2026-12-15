"""NSE clock in IST (hours, holidays) and plain HTTP helpers shared by the app."""
import json
import time
import urllib.parse
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd

from sm.market import DATA, HOLI, IST, UA, get, get_json, now_ist, is_trading_day, market_status, is_open, session_minutes, minute_now, holidays
