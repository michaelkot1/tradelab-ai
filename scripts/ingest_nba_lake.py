"""Copy the publisher NBA parquet lake into TradeLab and validate it.

Run from tradelab-ai:

    python scripts/ingest_nba_lake.py
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ingestion.nba.pipeline import main

if __name__ == "__main__":
    main()
