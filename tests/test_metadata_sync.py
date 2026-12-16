"""Column metadata sync: plan is idempotent after apply; semantics stay honest."""

from __future__ import annotations

import unittest

from query.metadata_sync import PLACEHOLDER_DEFINITIONS, metadata_summary, plan_sync
from query.research import _readonly_postgres
from query.semantics import UNDOCUMENTED, definition_for


class MetadataSyncTests(unittest.TestCase):
    def test_unknown_column_is_marked_undocumented(self) -> None:
        card = definition_for("nba_made_up", "zzzz_unknown", "double", None)
        self.assertEqual(card["definition_status"], UNDOCUMENTED)
        self.assertIn("Undocumented in source", card["definition"])

    def test_registry_has_no_placeholders_after_sync(self) -> None:
        connection = _readonly_postgres()
        try:
            with connection.cursor() as cursor:
                # RealDictCursor not required for summary
                pass
            from psycopg2.extras import RealDictCursor

            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                summary = metadata_summary(cursor)
                plan = plan_sync(cursor)
        finally:
            connection.close()
        self.assertEqual(summary["placeholders"], 0)
        self.assertEqual(summary["total"], 829)
        self.assertEqual(plan["rows_to_update"], 0)
        self.assertGreater(summary["documented"], 0)
        self.assertGreater(summary["undocumented"], 0)


if __name__ == "__main__":
    unittest.main()
