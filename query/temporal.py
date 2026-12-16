"""Prediction-time eligibility. Does not drop rows and does not invent clocks.

Historical research is the only approved mode for the validated NBA datasets.
Pregame and live research stay blocked. A dataset can be historically approved
and still be ineligible as a feature when its clock is missing or retrospective.

Two different things are kept apart here:

* **Authorization** decides whether a research mode may be used on a dataset.
  It needs BOTH the global approval of the mode and the independent approval of
  the dataset for that mode. See :func:`authorize_research`.
* **Temporal rules** (``raw.dataset_temporal_rules``) are predicates: they say
  which rows would be knowable at a prediction time if the mode were approved.
  The stored ``allowed`` bit means the predicate can be satisfied. It never
  grants, widens, or replaces authorization. See :func:`label_rule`.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping

from query.semantics import PREDICTION_FEATURE_BLOCKED, RETROSPECTIVE_ELIGIBILITY, timestamp_inventory

# Global, human-granted approval of each research mode. Pregame and live are not approved.
GLOBAL_MODE_APPROVALS: dict[str, bool] = {"historical": True, "pregame": False, "live": False}
APPROVED_RESEARCH_MODES = frozenset(mode for mode, approved in GLOBAL_MODE_APPROVALS.items() if approved)
KNOWN_RESEARCH_MODES = frozenset({"historical", "pregame", "live"})

# The independent dataset-level approval flag for each mode.
_DATASET_APPROVAL_KEY = {
    "historical": "historically_research_approved",
    "pregame": "pregame_research_approved",
    "live": "live_research_approved",
}

RULE_SEMANTICS = "predicate"

_MODE_TO_USE = {
    "historical": "historical_performance",
    "pregame": "pregame_prediction",
    "live": "live_prediction",
}


def global_mode_approved(mode: str, mode_approvals: Mapping[str, bool] | None = None) -> bool:
    """Whether the research mode itself is approved. Unknown modes are not."""

    approvals = GLOBAL_MODE_APPROVALS if mode_approvals is None else mode_approvals
    return bool(approvals.get(mode.strip().lower(), False))


def authorize_research(
    mode: str,
    dataset: Mapping[str, Any],
    mode_approvals: Mapping[str, bool] | None = None,
) -> dict[str, Any]:
    """Authorization = global mode approval AND dataset-level approval for that mode.

    Temporal rules are not an input. A rule whose ``allowed`` bit is true cannot
    authorize a mode, and a missing rule cannot revoke one.
    """

    key = mode.strip().lower()
    mode_ok = key in KNOWN_RESEARCH_MODES and global_mode_approved(key, mode_approvals)
    dataset_key = _DATASET_APPROVAL_KEY.get(key)
    dataset_ok = bool(dataset_key and dataset.get(dataset_key))
    return {
        "research_mode": key,
        "global_mode_approved": mode_ok,
        "dataset_research_approved": dataset_ok,
        "authorized": mode_ok and dataset_ok,
    }


def label_rule(rule: Mapping[str, Any]) -> dict[str, Any]:
    """Label a stored temporal rule as a predicate. The input is not modified.

    ``allowed`` is kept for compatibility. It is the stored predicate bit:
    whether the rule's condition can be satisfied for this use. It is not an
    authorization and never feeds :func:`authorize_research`.
    """

    labeled = dict(rule)
    labeled["temporal_predicate_satisfiable"] = bool(rule.get("allowed"))
    labeled["rule_semantics"] = RULE_SEMANTICS
    labeled["grants_research_authorization"] = False
    return labeled


def require_global_mode_approval(mode: str, mode_approvals: Mapping[str, bool] | None = None) -> None:
    """Raise ``PermissionError`` when a known mode lacks global approval."""

    if mode in KNOWN_RESEARCH_MODES and not global_mode_approved(mode, mode_approvals):
        raise PermissionError(f"{mode} research is not approved.")


def parse_prediction_time(value: str | datetime) -> datetime:
    """Parse an ISO-8601 instant. ``Z`` is UTC. Naive values are rejected."""

    if isinstance(value, datetime):
        parsed = value
    else:
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError("prediction_time must include a timezone. Use a Z or an explicit offset.")
    return parsed.astimezone(timezone.utc)


def assess_dataset(
    dataset: dict[str, Any],
    *,
    prediction_time: datetime,
    research_mode: str,
    mode_approvals: Mapping[str, bool] | None = None,
) -> dict[str, Any]:
    """Explain one dataset at ``prediction_time``.

    ``dataset`` is a catalog record: name, temporal_eligibility, approval flags,
    temporal rules, and column names. This function does not query fact rows.
    """

    mode = research_mode.strip().lower()
    name = str(dataset["name"])
    eligibility = str(dataset.get("temporal_eligibility") or "")
    rules = list(dataset.get("rules") or [])
    columns = list(dataset.get("columns") or [])
    column_names = {str(column["column_name"]) for column in columns}
    inventory = timestamp_inventory(column_names, name)
    use_name = _MODE_TO_USE.get(mode)
    matching = [rule for rule in rules if rule.get("use_name") == use_name]
    rule = matching[0] if matching else None
    warnings: list[str] = []
    errors: list[str] = []
    assumptions: list[str] = []

    _column_warnings(columns, warnings)
    _eligibility_warnings(name, eligibility, warnings, assumptions)

    authorization = authorize_research(mode, dataset, mode_approvals)
    mode_approved = authorization["authorized"]
    if mode not in KNOWN_RESEARCH_MODES:
        errors.append(
            f"Unknown research_mode {research_mode!r}. Use historical, pregame, or live."
        )
    elif not authorization["global_mode_approved"]:
        errors.append(
            f"{mode} research is not approved. Historical research is the approved mode for "
            "validated NBA datasets. This check does not remove rows or certify a feature."
        )
        if rule and rule.get("allowed"):
            warnings.append(
                f"The registered {use_name} predicate would have been: {rule.get('predicate_sql')}. "
                "That predicate does not approve the mode or the dataset."
            )
        elif rule:
            warnings.append(f"Registered {use_name} rule: {rule.get('lag_rule')}")
    elif not authorization["dataset_research_approved"]:
        errors.append(
            f"{name} is not {'historically' if mode == 'historical' else mode} research-approved. "
            f"validation_status={dataset.get('validation_status')!s}; "
            f"kind={dataset.get('kind')!s}."
        )
        if rule and rule.get("allowed"):
            warnings.append(
                f"The registered {use_name} predicate is not an approval of {name}: {rule.get('predicate_sql')}"
            )
    elif eligibility in PREDICTION_FEATURE_BLOCKED or (rule is not None and not rule.get("allowed")):
        reason = rule.get("lag_rule") if rule else eligibility
        errors.append(
            f"{name} is not eligible as a feature at {prediction_time.isoformat()}. {reason}"
        )
    elif rule is None:
        errors.append(f"{name} has no registered {use_name} rule.")
    else:
        warnings.append(
            f"Apply this predicate yourself; the check does not filter rows: {rule.get('predicate_sql')}"
        )
        warnings.append(str(rule.get("lag_rule")))

    if eligibility in RETROSPECTIVE_ELIGIBILITY:
        warnings.append(f"{name} is retrospective ({eligibility}).")
    if "game_date" in str(rule.get("predicate_sql") if rule else "") and "game_date" not in column_names:
        assumptions.append(
            "The registered lag mentions game_date, which is not a column on this dataset. "
            "Applying it requires a join to schedule or games. That join was not verified here."
        )
    if name == "nba.schedule":
        assumptions.append(
            "start_time matches the opening-night Eastern tip in the contract sample. "
            "The publisher's scheduleleaguev2 conversion is not reimplemented here. Eastern-date agreement "
            "with game_date is checked by query.validation (results: docs/data_sources/"
            "nba_schedule_and_crosswalk_validation.json). It is a scheduled start, never actual tip-off."
        )
    if name == "polymarket.prices":
        warnings.append(
            "Do not interpolate missing price observations. The series is the first outcome token only."
        )
    if name == "nba.betting_lines":
        errors.append(
            "Closing lines have no publication or observation timestamp. "
            "They are flagged as retrospective comparisons and are not eligible features."
        )

    feature_eligible = mode_approved and not errors
    requires_lag = eligibility in {
        "postgame_results_prior_game_lag_only",
        "game_clock_not_utc",
        "publication_time_before_prediction",
        "collection_time_not_interchangeable_with_update",
        "scheduled_tip_not_actual",
        "collection_date_after_price_window",
        "fetch_date_after_price_window",
    }
    return {
        "dataset": name,
        "research_mode": mode,
        "mode_approved": mode_approved,
        "global_mode_approved": authorization["global_mode_approved"],
        "dataset_research_approved": authorization["dataset_research_approved"],
        "authorized": authorization["authorized"],
        "rule_semantics": RULE_SEMANTICS,
        "feature_eligible": feature_eligible,
        "conditional": feature_eligible and bool(warnings),
        "retrospective": eligibility in RETROSPECTIVE_ELIGIBILITY,
        "requires_lag": requires_lag,
        "temporal_eligibility": eligibility,
        "rule": None if rule is None else label_rule(rule),
        "availability_timestamps": inventory,
        "warnings": _unique(warnings),
        "errors": _unique(errors),
        "assumptions_unverified": _unique(assumptions),
    }


def assess_request(
    datasets: list[dict[str, Any]],
    *,
    prediction_time: datetime,
    research_mode: str,
    mode_approvals: Mapping[str, bool] | None = None,
) -> dict[str, Any]:
    """Combine per-dataset assessments. One blocked dataset blocks the request."""

    mode = research_mode.strip().lower()
    details = [
        assess_dataset(dataset, prediction_time=prediction_time, research_mode=mode, mode_approvals=mode_approvals)
        for dataset in datasets
    ]
    warnings = [item for detail in details for item in detail["warnings"]]
    errors = [item for detail in details for item in detail["errors"]]
    assumptions = [item for detail in details for item in detail["assumptions_unverified"]]
    mode_ok = mode in KNOWN_RESEARCH_MODES and global_mode_approved(mode, mode_approvals)
    if mode in KNOWN_RESEARCH_MODES and not mode_ok:
        errors.insert(
            0,
            f"{mode} research remains unapproved for every dataset. No rows were removed.",
        )
    authorized = mode_ok and bool(details) and all(detail["authorized"] for detail in details)
    eligible = authorized and all(detail["feature_eligible"] for detail in details) and not any(
        detail["errors"] for detail in details
    )
    return {
        "research_mode": mode,
        "prediction_time": prediction_time.isoformat(),
        "mode_approved": mode_ok,
        "authorized": authorized,
        "eligible": eligible,
        "conditional": eligible and bool(warnings),
        "datasets": details,
        "warnings": _unique(warnings),
        "errors": _unique(errors),
        "assumptions_unverified": _unique(assumptions),
        "rows_removed": 0,
    }


def _column_warnings(columns: list[dict[str, Any]], warnings: list[str]) -> None:
    for column in columns:
        kind = column.get("temporal_class")
        name = column.get("column_name")
        if kind == "game_clock_elapsed":
            warnings.append(
                f"{name} is game-clock seconds, not UTC. Do not add it to scheduled tip or join it to Polymarket timestamp_utc."
            )
        elif kind == "scheduled_time":
            warnings.append(f"{name} is scheduled time, not actual tip-off.")
        elif kind == "publication_time":
            warnings.append(
                f"{name} must be earlier than the prediction time. A missing row does not prove the opposite fact."
            )
        elif kind == "calendar_date":
            warnings.append(f"{name} is a calendar date. Do not treat it as a UTC timestamp.")
        elif kind == "retrospective":
            warnings.append(f"{name} is retrospective and is not an observation time.")


def _eligibility_warnings(
    name: str,
    eligibility: str,
    warnings: list[str],
    assumptions: list[str],
) -> None:
    if eligibility == "game_clock_not_utc":
        warnings.append(f"{name}: do not align play-by-play or rotations to Polymarket UTC timestamps.")
    elif eligibility == "publication_time_before_prediction":
        warnings.append(f"{name}: a report is usable only after publication. Absence is not evidence a player is healthy.")
    elif eligibility == "scheduled_tip_not_actual":
        warnings.append(f"{name}: scheduled start is not actual tip-off. status is not a pregame feature.")
    elif eligibility == "collection_time_not_interchangeable_with_update":
        warnings.append(f"{name}: fetched_at is the availability clock. updated_at can be earlier.")
    elif eligibility in {"fetch_date_after_price_window", "collection_date_after_price_window", "no_price_window_overlap"}:
        warnings.append(f"{name}: stored dates do not cover the Polymarket price window.")
    elif eligibility == "identity_latest_name_only":
        assumptions.append(f"{name} stores the latest name, not the name on the game date.")
    elif eligibility == "identity_no_tip_clock":
        warnings.append(f"{name} has no tip timestamp. Do not fill one from game_date.")


def _unique(items: list[str]) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for item in items:
        if not item or item in seen:
            continue
        seen.add(item)
        ordered.append(item)
    return ordered
