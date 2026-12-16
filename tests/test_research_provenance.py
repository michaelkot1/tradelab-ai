"""Provenance store tests against the local TradeLab PostgreSQL."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from query.provenance_store import (
    find_steps_by_hash,
    finish_experiment,
    get_experiment,
    list_experiments,
    parameter_manifest,
    record_step,
    reproduce,
    result_fingerprint,
    save_result_parquet,
    start_experiment,
)
from query.research import QueryResult, ResearchProvenance, ResearchQueryError


class ProvenanceStoreTests(unittest.TestCase):
    def test_parameter_manifest_omits_values(self) -> None:
        manifest = parameter_manifest(["secret-value", 3])
        self.assertEqual(manifest[0]["type"], "str")
        self.assertFalse(manifest[0]["value_stored"])
        self.assertNotIn("secret-value", str(manifest))

    def test_experiment_lifecycle_and_reproduce(self) -> None:
        experiment = start_experiment(
            agent_id="unit-test",
            objective=f"provenance unit {uuid4().hex[:8]}",
            hypothesis="steps round-trip",
            tags=["unit"],
        )
        step = record_step(
            experiment_id=experiment["experiment_id"],
            step_type="query",
            execution_status="succeeded",
            sql_text="SELECT 1 AS one",
            parameters=[1],
            dataset_names=["crosswalk.game_mappings"],
            source_revisions={"crosswalk.game_mappings": "overlap-2026-12-12"},
            crosswalk_revision="overlap-2026-12-12",
            research_mode_requested="historical",
            runtime_seconds=0.01,
            row_count=1,
            truncated=False,
            warnings=["demo"],
        )
        rejected = record_step(
            experiment_id=experiment["experiment_id"],
            step_type="query",
            execution_status="rejected",
            sql_text="SELECT 1",
            research_mode_requested="pregame",
            error_class="ResearchModeError",
            error_message="pregame research is not approved. password=should-not-persist",
        )
        self.assertNotIn("should-not-persist", rejected["error_message"])
        self.assertNotIn("password=", rejected["error_message"].lower())
        finish_experiment(experiment["experiment_id"], "completed")
        history = get_experiment(experiment["experiment_id"])
        self.assertEqual(history["experiment"]["status"], "completed")
        self.assertEqual(len(history["steps"]), 2)
        plan = reproduce(experiment["experiment_id"])
        self.assertEqual(plan["steps"][0]["sql_text"], "SELECT 1 AS one")
        self.assertEqual(plan["steps"][0]["sql_sha256"], step["sql_sha256"])
        self.assertTrue(find_steps_by_hash(step["sql_sha256"]))
        listed = list_experiments(agent_id="unit-test", objective_contains="provenance unit", limit=5)
        self.assertTrue(any(item["experiment_id"] == experiment["experiment_id"] for item in listed))
        with self.assertRaises(ResearchQueryError):
            start_experiment(agent_id="unit-test", objective="x", research_mode="pregame")

    def test_save_result_parquet_local_only(self) -> None:
        result = QueryResult(
            columns=[{"name": "one", "type": "INTEGER"}],
            rows=[{"one": 1}],
            row_count=1,
            truncated=False,
            execution_seconds=0.0,
            revisions={},
            temporal_warnings=[],
            data_quality_warnings=[],
            provenance=ResearchProvenance(
                transformation_id="t",
                query_hash="a" * 64,
                dataset_names=[],
                source_revisions={},
                curated_revisions={},
                crosswalk_revision=None,
                prediction_time=None,
                validation_status={},
                execution_seconds=0.0,
                row_count=1,
                truncated=False,
                warnings=[],
                exceptions=[],
                parameter_count=0,
            ),
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "out.parquet"
            meta = save_result_parquet(result, path)
            self.assertTrue(Path(meta["output_ref"]).is_file())
            self.assertEqual(meta["output_row_count"], 1)
            self.assertEqual(len(meta["output_sha256"]), 64)
            self.assertEqual(meta["result_fingerprint_sha256"], result_fingerprint(result))
        with self.assertRaises(ResearchQueryError):
            save_result_parquet(result, "gs://tradelab-data-lake/nope.parquet")


if __name__ == "__main__":
    unittest.main()
