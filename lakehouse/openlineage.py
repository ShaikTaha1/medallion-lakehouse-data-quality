"""Emit OpenLineage-compatible JSON run events (START / COMPLETE / FAIL) with zero external deps."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def build_openlineage_event(
    event_type: str,
    job_name: str,
    inputs: list[str],
    outputs: list[str],
    namespace: str = "shaik.medallion.lakehouse",
    run_id: str | None = None,
    facets: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if event_type not in {"START", "COMPLETE", "FAIL"}:
        raise ValueError(f"Invalid OpenLineage eventType: {event_type}")
    return {
        "eventType": event_type,
        "eventTime": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "producer": "https://github.com/ShaikTaha1/medallion-lakehouse-data-quality",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "run": {"runId": run_id or str(uuid.uuid4()), "facets": facets or {}},
        "job": {"namespace": namespace, "name": job_name},
        "inputs": [{"namespace": namespace, "name": ds} for ds in inputs],
        "outputs": [{"namespace": namespace, "name": ds} for ds in outputs],
    }


def write_openlineage_event(event: dict[str, Any], out_path: Path) -> Path:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(event) + "\n")
    return out_path
