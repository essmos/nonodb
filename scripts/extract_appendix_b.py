#!/usr/bin/env python3
"""Extract the 17-section Appendix B acceptance matrix to JSON.

Only sections 1..17 are part of the matrix. The trailing "Znane słabe punkty"
checklist and the five threshold checkboxes are intentionally excluded.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs" / "sharding-todo.md"
OUT = ROOT / "nonodb-daemon" / "tests" / "fixtures" / "appendix-b-matrix.json"

# Operations without a collection-scoped sharded implementation. Everything
# else in sections 1-10 and 13-17 has a sharded path; section 11/12/14 are
# handled explicitly because they mix global HTTP and sharded-specific pages.
NO_SHARDED_PATH = {
    1: {"batch", "write_batch"},
    2: {"explain", "cursor_aggregate", "watch"},
    3: {"sql", "explain_sql", "Cross-shard $lookup", "timeseries rollups"},
    4: {
        "unique index",
        "create_text_index", "drop_text_index", "list_text_indexes",
        "create_fuzzy_index", "drop_fuzzy_index", "list_fuzzy_indexes",
        "create_vector_index", "drop_vector_index", "list_vector_indexes",
        "vector_search", "search", "search_all", "fuzzy", "hybrid_search",
        "reindex", "index_status",
    },
    5: None,
    6: {"History after a metaField/time change in timeseries"},
    7: None,
    8: None,
    9: None,
    10: {"resize_map", "database_stats", "get_quota", "set_quota", "sync", "map_info"},
    11: {
        "/v1/backups", "/v1/backups/jobs", "/v1/backups/jobs/:id/run",
        "/v1/backups/keygen, /secret", "/v1/import",
        "/v1/import/browse, /run, /status",
        "/v1/restore/preflight, /v1/restore",
        "Backup/restore verification: count, checksum, catalog, missing shards",
    },
    12: None,
    13: {
        "listCollections", "create, drop", "find, getMore, killCursors",
        "insert, update, delete, findAndModify", "count, distinct, aggregate",
        "createIndexes, listIndexes, dropIndexes",
        "listDatabases, dbStats, collStats", "Cross-shard transactions",
    },
    14: {
        "Playground SQL", "Dashboard", "Storage", "Database settings",
        "Database export/import", "Backups", "Import",
        "Eventing", "Streams", "Graph", "Replication", "Cluster",
        "Collection Changes", "Collection Search", "Collection Metrics",
        "Collection Settings", "Collection Export JSON/CSV",
        "Collection Import JSON/NDJSON/CSV", "Bulk delete / bulk set field",
    },
    15: set(),
    16: set(),
    17: {"backup/restore czas i rozmiar", "replication lag"},
}

# HTTP/database pages in sections 11/14 that are genuinely global.
GLOBAL_HTTP_PATHS = {
    11: {
        "/healthz, /readyz, /readyz/write", "/metrics, /metrics/prometheus",
        "/v1/capabilities", "/v1/server", "/v1/network, firewall", "/v1/auth",
    },
}


def clean(text: str) -> str:
    return re.sub(r"\s+", " ", text.strip()).rstrip(".")


def capability_for(section: int, name: str) -> str:
    if section in GLOBAL_HTTP_PATHS and name in GLOBAL_HTTP_PATHS[section]:
        return "tak"
    unsupported = NO_SHARDED_PATH.get(section)
    if unsupported is None:
        return "nie"
    return "nie" if name in unsupported else "tak"


def main() -> None:
    source = DOC.read_text(encoding="utf-8")
    appendix = source[source.index("## Appendix B") :]
    end_markers = ("## Known weaknesses / risks", "## Znane słabe punkty")
    end = min(appendix.index(marker) for marker in end_markers if marker in appendix)
    appendix = appendix[:end]

    section: int | None = None
    title = ""
    records: list[dict] = []
    per_section: dict[int, int] = {}
    thresholds = 0

    for line in appendix.splitlines():
        heading = re.match(r"^### (\d+)\. (.+)$", line)
        if heading:
            section = int(heading.group(1))
            title = heading.group(2).strip()
            continue
        checkbox = re.match(r"^- \[([ x~])\] (.*)$", line)
        if not checkbox:
            continue

        raw = clean(checkbox.group(2))
        if section is None:
            # The five global gate thresholds are part of Appendix B's 219
            # checkboxes but are not one of the 17 feature sections.
            thresholds += 1
            records.append(
                {
                    "id": f"gate-{thresholds:03d}",
                    "kind": "threshold",
                    "section": None,
                    "section_title": "Progi gate",
                    "name": raw,
                    "description": raw,
                    "functional": False,
                    "performance": True,
                    "surface": "gate",
                    "expected": "gate_threshold",
                    "capability": "n/a",
                    "status": "pending",
                    "evidence": [],
                }
            )
            continue
        name = clean(re.split(r"\s+(?:—|-)\s+", raw, maxsplit=1)[0]).replace("`", "")
        per_section[section] = per_section.get(section, 0) + 1
        functional = section in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16)
        performance = "F/P" in raw or section == 17
        if section == 15:
            surface = "regression"
        elif section == 14:
            surface = "http"
        elif section == 17:
            surface = "performance"
        else:
            surface = "api"

        records.append(
            {
                "id": f"s{section:02d}-{per_section[section]:03d}",
                "kind": "item",
                "section": section,
                "section_title": title,
                "name": name,
                "description": raw,
                "functional": functional,
                "performance": performance,
                "surface": surface,
                "expected": "parity_or_typed_error",
                "capability": capability_for(section, name),
                "status": "pending",
                "evidence": [],
            }
        )

    assert len(records) == 219, f"expected 219 matrix records, got {len(records)}"
    assert len(per_section) == 17, f"expected 17 sections, got {len(per_section)}"
    assert thresholds == 5, f"expected 5 gate thresholds, got {thresholds}"
    assert len({row["id"] for row in records}) == 219
    assert all(row.get("capability") in ("tak", "nie", "n/a") for row in records)
    assert sum(row["capability"] == "tak" for row in records) > 0
    assert sum(row["capability"] == "nie" for row in records) > 0
    expected_per_section = {
        1: 10, 2: 8, 3: 5, 4: 21, 5: 19, 6: 5, 7: 12, 8: 16, 9: 10,
        10: 12, 11: 14, 12: 12, 13: 9, 14: 30, 15: 8, 16: 10, 17: 13,
    }
    assert per_section == expected_per_section, (
        f"section drift: expected {expected_per_section}, got {per_section}"
    )

    OUT.write_text(
        json.dumps(
            {
                "source": "docs/sharding-todo.md#appendix-b",
                "total": len(records),
                "sections": len(per_section),
                "thresholds": thresholds,
                "per_section": {str(k): v for k, v in sorted(per_section.items())},
                "items": records,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
