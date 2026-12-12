#!/usr/bin/env python3
"""Legacy entry point. Exits before reading the dropped PostgreSQL price and trade tables."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion.polymarket_nba_lake import main

if __name__ == "__main__":
    raise SystemExit(main())
