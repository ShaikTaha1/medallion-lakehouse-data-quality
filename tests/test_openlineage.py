"""Tests for OpenLineage event emission."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from lakehouse.openlineage import build_openlineage_event, write_openlineage_event


class TestOpenLineage(unittest.TestCase):
    def test_emits_valid_openlineage_complete_event(self) -> None:
        ev = build_openlineage_event("COMPLETE", "bronze_to_gold", ["raw.orders"], ["gold.fact_orders"], facets={"row_count": 5})
        self.assertEqual(ev["eventType"], "COMPLETE")
        self.assertEqual(ev["inputs"][0]["name"], "raw.orders")
        self.assertEqual(ev["outputs"][0]["name"], "gold.fact_orders")
        with tempfile.TemporaryDirectory() as tmp:
            p = write_openlineage_event(ev, Path(tmp) / "lineage.jsonl")
            parsed = json.loads(p.read_text(encoding="utf-8").strip())
            self.assertEqual(parsed["job"]["name"], "bronze_to_gold")


if __name__ == "__main__":
    unittest.main()
