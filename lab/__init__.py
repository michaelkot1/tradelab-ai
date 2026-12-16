"""TradeLab research lab: deterministic experiment pipeline.

Phase 0 has no LLM and no LangGraph. Everything here is repeatable Python that
later agent tools will call. Historical research only.
"""

from lab.contracts import (  # noqa: F401
    ConfidenceTiers,
    ExperimentSpec,
    FeatureSpec,
    GateResult,
    ModelSpec,
    RunRecord,
    StrategySpec,
    ValidationSpec,
    load_spec,
)
