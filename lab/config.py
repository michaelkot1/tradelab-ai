"""Fixed settings for the lab pipeline.

Pass/fail on performance is a human decision. Nothing here is a performance
threshold. The values below control data handling and reproducibility.
"""

from __future__ import annotations

from pathlib import Path

AGENT_ID = "lab-runner"
RESEARCH_MODE = "historical"

# Staleness limits are a spec parameter. The cohort always fetches this far back
# so the report can show how many games each limit would keep.
PRICE_LOOKBACK_MINUTES = 360
STALENESS_SENSITIVITY_MINUTES = (60, 120, 180, 360)

# Assumed time for a game to finish after its scheduled start. A feature built
# from a prior game gets source_max_ts = prior scheduled start + this allowance.
GAME_COMPLETION_ALLOWANCE_HOURS = 4

# Point-in-time recomputation gate.
RECOMPUTE_SAMPLE_GAMES = 60
RECOMPUTE_TOLERANCE = 1e-9

CALIBRATION_BINS = 10
PROBABILITY_CLIP = 1e-6
MARKET_FEATURE_CLIP = 0.01
INNER_VALIDATION_FRACTION = 0.2
QUERY_TIMEOUT_SECONDS = 600.0
FEATURE_DAYS_REST_CAP = 7


def lab_output_root() -> Path:
    from query.provenance_store import research_output_root

    return research_output_root() / "lab"
