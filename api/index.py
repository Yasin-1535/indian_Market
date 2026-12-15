"""Vercel secondary entrypoint delegating directly to `app.handler`."""
import os
import sys
from pathlib import Path

os.environ.setdefault("VERCEL", "1")

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from app import Handler, handler  # noqa: E402, F401
