#!/usr/bin/env python3
"""Entry point for the Hugging Face Polymarket NBA importer.

import, resume, validate, and all exit immediately. The PostgreSQL price and
trade tables were dropped. download, dry-run, migrate, and status still run.
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion.huggingface_polymarket_nba import main

if __name__ == "__main__":
    raise SystemExit(main())
