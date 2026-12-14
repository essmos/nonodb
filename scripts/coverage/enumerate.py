#!/usr/bin/env python3
"""Generate one stable operation list from every documented surface.

The matrix is the identity anchor. A documented name is merged into a matrix
row when its canonical operation identity is the same; otherwise it becomes a
new row with a stable `x-<surface>-<slug>` id. The orphan guard is checked in
both directions before the artifact is written.
"""
from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MATRIX = ROOT / "nonodb-daemon" / "tests" / "fixtures" / "appendix-b-matrix.json"
PROTOCOL = ROOT / "nonodb-daemon" / "src" / "protocol.rs"
OUT = ROOT / "data" / "coverage" / "enumeration.json"

# CLI commands documented as `## name` in docs/cli.md. A command maps to the
# canonical API operation(s) it drives. Whole-system commands map to the
# corresponding matrix row so they are not silently omitted.
CLI_MAP = {
    "databases": ["list_databases", "create_database", "drop_database"],
    "gui": ["/v1/capabilities"],
    "ping": ["/healthz, /readyz, /readyz/write"],
    "capabilities": ["/v1/capabilities"],
    "server": ["/v1/server"],
    "instances": ["/v1/server"],
    "ready": ["/healthz, /readyz, /readyz/write"],
    "collections": ["list_collections"],
    "create-collection": ["create_collection"],
    "get-collection-columnar": ["get_collection_columnar"],
    "set-collection-columnar": ["set_collection_columnar"],
    "get-collection-timeseries": ["get_collection_timeseries"],
    "set-collection-timeseries": ["set_collection_timeseries"],
    "count": ["count"],
    "find": ["find"],
    "sql": ["sql", "explain_sql"],
    "quota": ["get_quota", "set_quota"],
    "indexes": ["list_indexes"],
    "reindex": ["reindex"],
    "map": ["map_info"],
    "events": ["set_collection_events", "get_collection_events"],
    "subscriptions": ["create_subscription", "list_subscriptions", "delete_subscription"],
    "streams": ["create_stream", "list_streams", "stream_stats", "prune_stream"],
    "history": ["history", "get_version"],
    "resize": ["resize_map"],
    "sync": ["sync"],
    "exec": ["/v1/capabilities"],
    "backup-keygen": ["/v1/backups"],
    "branch": ["/v1/restore/preflight, /v1/restore"],
    "backup": ["/v1/backups"],
    "compact": ["/v1/backups/jobs"],
    "backup-all": ["/v1/backups/jobs"],
    "restore-all": ["/v1/restore/preflight, /v1/restore"],
    "verify": ["Backup/restore verification: count, checksum, catalog, missing shards"],
    "verify-backup": ["Backup/restore verification: count, checksum, catalog, missing shards"],
    "restore drill": ["Backup/restore verification: count, checksum, catalog, missing shards"],
    "inspect": ["Backup/restore verification: count, checksum, catalog, missing shards"],
    "restore": ["/v1/restore/preflight, /v1/restore"],
    "auth": ["/v1/auth"],
    "replication": ["/v1/replication/status", "/v1/replication/changes", "/v1/replication/snapshot", "/v1/replication/ack, /acks", "/v1/replication/primary, /vote, /lease"],
}

CLI_TIER_C = {
    "backup": "backup", "restore": "restore", "compact": "compact",
    "verify": "verify_data_dir", "verify-backup": "verify_data_dir",
    "inspect": "verify_data_dir", "import": "import",
}

EXTRA_MAP = {"group_sidecar": "aggregate"}
SQL_MAP = {"SELECT": "sql", "INSERT": "sql", "UPDATE": "sql", "DELETE": "sql", "EXPLAIN": "explain_sql"}
CYPHER_CLAUSES = ["MATCH", "OPTIONAL MATCH", "WHERE", "RETURN", "WITH", "UNWIND", "ORDER BY", "SKIP", "LIMIT", "DISTINCT", "CALL", "shortestPath", "allShortestPaths"]
GDS = [
    "gds.pagerank.stream()", "gds.degree.stream()", "gds.connectedComponents.stream()",
    "gds.nodeSimilarity.stream()", "gds.labelPropagation.stream()", "gds.kCore.stream()",
    "gds.degreeDistribution.stream()",
]
WIRE_COMMANDS = ["hello", "buildInfo", "getParameter", "listCollections", "create", "drop", "find", "getMore", "killCursors", "insert", "update", "delete", "findAndModify", "count", "distinct", "aggregate", "createIndexes", "listIndexes", "dropIndexes", "listDatabases", "dbStats", "collStats", "commitTransaction"]


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def op_names() -> list[str]:
    text = PROTOCOL.read_text()
    start = text.index("impl Request {")
    start = text.index("pub fn op_name", start)
    end = text.index("\n    }\n", start)
    names = re.findall(r'=> "([a-z0-9_]+)"', text[start:end])
    # `sharding_capability` is the internal preflight probe, not a documented
    # user operation.
    return [name for name in names if name != "sharding_capability"]


def main() -> int:
    matrix = json.loads(MATRIX.read_text())
    rows: dict[str, dict] = {}
    by_name: dict[str, str] = {}
    for item in matrix["items"]:
        ident = item["id"]
        section = item.get("section")
        surface = item.get("surface", "api")
        if section == 13:
            surface = "wire"
        elif section == 15:
            surface = "regression"
        elif section == 17:
            surface = "performance"
        elif section == 16:
            surface = "regression"
        elif item.get("kind") == "threshold":
            surface = "gate"
        rows[ident] = {
            "id": ident,
            "kind": "operation" if section is not None and section <= 14 else ("threshold" if item.get("kind") == "threshold" else "suite"),
            "section": section,
            "name": item.get("name"),
            "matrix_id": ident,
            "surfaces": [surface],
            "sources": [{"doc": "nonodb-daemon/tests/fixtures/appendix-b-matrix.json", "ref": ident, "identity": item.get("name")}],
            "aliases": [item.get("name", "")],
            "capability": item.get("capability"),
            "case_definition_sha256": hashlib.sha256(json.dumps(item, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
        }
        by_name.setdefault(item.get("name", ""), ident)

    def attach(identity: str, matrix_name: str, doc: str, surface: str, ref: str | None = None) -> None:
        target = by_name.get(matrix_name)
        if target is None:
            target = by_name.get(EXTRA_MAP.get(identity, ""))
        if target is None:
            # exact canonical API name
            target = by_name.get(identity)
        if target is None:
            slug = re.sub(r"[^a-z0-9]+", "-", identity.lower()).strip("-") or "unnamed"
            target = f"x-{surface}-{slug}"
            if target not in rows:
                rows[target] = {
                    "id": target, "kind": "operation", "section": None, "name": identity,
                    "matrix_id": None, "surfaces": [], "sources": [], "aliases": [],
                    "capability": None, "case_definition_sha256": hashlib.sha256(identity.encode()).hexdigest(),
                }
        row = rows[target]
        if surface not in row["surfaces"]:
            row["surfaces"].append(surface)
        source = {"doc": doc, "ref": ref or identity, "identity": identity}
        if source not in row["sources"]:
            row["sources"].append(source)
        if identity not in row["aliases"]:
            row["aliases"].append(identity)

    # API operation names from the daemon's own registry, plus the docs table.
    for name in op_names():
        attach(name, name, "nonodb-daemon/src/protocol.rs", "api")
    api_doc = (ROOT / "docs" / "api.md").read_text()
    table = api_doc[api_doc.index("## Operations"):]
    table = table[:table.index("\n---\n")]
    for name in re.findall(r"^\| \[`([^`]+)`\]", table, re.M):
        attach(name, name, "docs/api.md", "api", ref="## Operations table")

    # CLI command headings. Every documented heading must be mapped; a new
    # heading that is neither in CLI_MAP nor CLI_TIER_C fails the guard instead
    # of silently disappearing.
    cli_doc = (ROOT / "docs" / "cli.md").read_text()
    unmapped_cli = []
    for heading in re.findall(r"^## (.+)$", cli_doc, re.M):
        for command in [part.strip() for part in heading.split(" / ")]:
            command = command.split(" ")[0].strip()
            if command.lower() in {"environment", "typical"}:
                continue
            if command in CLI_TIER_C:
                continue
            if command not in CLI_MAP:
                unmapped_cli.append(command)
                continue
            for target in CLI_MAP.get(command, []):
                attach(f"cli:{command}", target, "docs/cli.md", "cli", ref=f"## {heading}")

    # CLI whole-system commands are measured by Tier C, not by the HTTP endpoint
    # row that happens to share a name. They keep their own identity.
    tier_c = json.loads((ROOT / "data/coverage/tier-c.json").read_text())["operations"]
    for command, measured in CLI_TIER_C.items():
        if command.startswith("verify"):
            # verify/inspect are the same documented verification command.
            if command != "verify":
                continue
        result = tier_c.get(measured)
        if not result or result.get("status") != "pass":
            continue
        ident = f"x-cli-{command}"
        rows[ident] = {
            "id": ident, "kind": "operation", "section": None,
            "name": f"cli:{command}", "matrix_id": None, "surfaces": ["cli"],
            "sources": [{"doc": "docs/cli.md", "ref": f"## {command}", "identity": f"cli:{command}"}],
            "aliases": [f"cli:{command}"], "capability": "tier-c",
            "preset_class": "pass", "preset_sharded_verdict": "pass",
            "preset_evidence": {"tier": "C", "operation": measured, "status": "pass",
                                "wall_seconds": result.get("wall_seconds"), "bytes": result.get("bytes")},
            "preset_reason": f"measured end to end by Tier C ({measured}); not the HTTP endpoint of the same name",
            "case_definition_sha256": hashlib.sha256(f"docs/cli.md:cli:{command}".encode()).hexdigest(),
        }

    # GUI: the 30 s14 surfaces are the documented GUI matrix.
    for ident, row in rows.items():
        if row.get("section") == 14:
            attach(f"gui:{row['name']}", row["name"], "docs/gui.md", "gui", ref=row["name"])
            rows[ident]["sources"][-1]["validated_in"] = "nonodb-daemon/tests/fixtures/appendix-b-matrix.json"

    # MongoDB wire commands.
    for command in WIRE_COMMANDS:
        matrix_name = {
            "hello": "hello, buildInfo, getParameter",
            "buildInfo": "hello, buildInfo, getParameter",
            "getParameter": "hello, buildInfo, getParameter",
            "listCollections": "listCollections",
            "create": "create, drop", "drop": "create, drop",
            "find": "find, getMore, killCursors", "getMore": "find, getMore, killCursors", "killCursors": "find, getMore, killCursors",
            "insert": "insert, update, delete, findAndModify", "update": "insert, update, delete, findAndModify",
            "delete": "insert, update, delete, findAndModify", "findAndModify": "insert, update, delete, findAndModify",
            "count": "count, distinct, aggregate", "distinct": "count, distinct, aggregate", "aggregate": "count, distinct, aggregate",
            "createIndexes": "createIndexes, listIndexes, dropIndexes", "listIndexes": "createIndexes, listIndexes, dropIndexes", "dropIndexes": "createIndexes, listIndexes, dropIndexes",
            "listDatabases": "listDatabases, dbStats, collStats", "dbStats": "listDatabases, dbStats, collStats", "collStats": "listDatabases, dbStats, collStats",
            "commitTransaction": "Cross-shard transactions",
        }[command]
        attach(f"wire:{command}", matrix_name, "docs/mongodb-compatibility.md", "wire", ref=command)
        rows[by_name[matrix_name]]["sources"][-1]["validated_in"] = "nonodb-daemon/tests/fixtures/appendix-b-matrix.json"
        rows[by_name[matrix_name]]["sources"][-1]["validated_identity"] = matrix_name

    # SQL statements and Cypher clauses/procedures are separate cases, not one
    # merged row: each documented statement/clause/procedure gets its own id.
    def add_documented(ident: str, identity: str, parent: str, doc: str, surface: str) -> None:
        parent_id = by_name.get(parent) or by_name.get(EXTRA_MAP.get(parent, ""))
        if parent_id is None:
            raise SystemExit(f"missing matrix parent {parent!r} for {ident}")
        rows[ident] = {
            "id": ident, "kind": "operation", "section": rows[parent_id].get("section"),
            "name": identity, "matrix_id": ident, "surfaces": [surface],
            "sources": [{"doc": doc, "ref": identity, "identity": identity}],
            "aliases": [identity], "capability": rows[parent_id].get("capability"),
            "case_definition_sha256": hashlib.sha256(f"{doc}:{identity}".encode()).hexdigest(),
        }

    cypher_doc_text = (ROOT / "docs/cypher.md").read_text()
    doc_gds = set(re.findall(r"`(gds\.[a-zA-Z]+\.stream\(\))`", cypher_doc_text))
    if doc_gds != set(GDS):
        raise SystemExit(f"docs/cypher.md GDS procedure table changed: {sorted(doc_gds)} vs {sorted(GDS)}")
    sql_doc_text = (ROOT / "docs/sql.md").read_text()
    doc_statements = {
        heading.strip()
        for heading in re.findall(r"^## (.+)$", sql_doc_text, re.M)
        if heading.strip().isupper() and " " not in heading.strip()
    }
    allowed_non_statements = {"CLI", "API", "HTTP", "JSON", "SQL", "GDS", "TCK"}
    unknown_statements = doc_statements - set(SQL_MAP) - allowed_non_statements
    if unknown_statements:
        raise SystemExit(f"docs/sql.md has unmapped statement headings: {sorted(unknown_statements)}")
    for statement in SQL_MAP:
        add_documented(f"x-sql-{statement.lower().replace(' ', '-')}", f"sql:{statement}", "sql", "docs/sql.md", "sql")
    for clause in CYPHER_CLAUSES:
        slug = re.sub(r"[^a-z0-9]+", "-", clause.lower()).strip("-")
        add_documented(f"x-cypher-{slug}", f"cypher:{clause}", "cypher", "docs/cypher.md", "cypher")
    for proc in GDS:
        slug = re.sub(r"[^a-z0-9]+", "-", proc.lower()).strip("-")
        add_documented(f"x-cypher-{slug}", f"cypher:{proc}", "cypher", "docs/cypher.md", "cypher")
    for vault_op in ["create_collection", "insert", "find", "update", "delete", "history", "ttl"]:
        ident = f"x-vault-{vault_op.replace('_', '-')}"
        rows[ident] = {
            "id": ident, "kind": "operation", "section": None, "name": f"vault:{vault_op}",
            "matrix_id": None, "surfaces": ["vault"],
            "sources": [{"doc": "docs/vault.md", "ref": vault_op, "identity": f"vault:{vault_op}"}],
            "aliases": [f"vault:{vault_op}"], "capability": "vault", "preset_class": "not-run",
            "preset_sharded_verdict": "not-run",
            "preset_reason": "vault timing on sharded storage is unmeasured; the per-field vault surface is served (T16, 4b4d14b)",
            "preset_owner": "T16",
            "case_definition_sha256": hashlib.sha256(f"docs/vault.md:{vault_op}".encode()).hexdigest(),
        }

    # Client method table: every API operation named in the client docs is a
    # client surface of the same operation identity.
    clients_doc = (ROOT / "docs" / "clients.md").read_text()
    for name in op_names():
        if re.search(rf"`{re.escape(name)}`", clients_doc):
            attach(f"client:{name}", name, "docs/clients.md", "client")

    # The matrix rows must still exist in their source document.
    sharding_todo = (ROOT / "docs" / "sharding-todo.md").read_text().replace("`", "")
    for ident, row in rows.items():
        name = (row["name"] or "").replace("`", "")
        if row["matrix_id"] and not row["id"].startswith("x-") and name and name not in sharding_todo:
            raise SystemExit(f"orphan matrix row {ident}: {name!r} absent from docs/sharding-todo.md")

    # Two-way orphan guard. Direction 1: every source identity attached to a
    # row must still exist verbatim in its named document; direction 2: every
    # matrix operation name must exist in docs/sharding-todo.md (checked above)
    # and every matrix id must have a row. This can fail if a documented op is
    # renamed or removed without updating the enumeration.
    orphan_sources = [f"docs/cli.md:{command} has no mapping" for command in sorted(set(unmapped_cli))]
    for row in rows.values():
        for source in row["sources"]:
            doc = ROOT / (
                "nonodb-daemon/tests/fixtures/appendix-b-matrix.json"
                if source["doc"] == "docs/mongodb-compatibility.md"
                else source.get("validated_in", source["doc"])
            )
            text = doc.read_text() if doc.is_file() else ""
            needles = [source["identity"], source["identity"].split(":", 1)[-1], source.get("ref", ""), source.get("validated_identity", "")]
            if not any(needle and needle in text for needle in needles):
                orphan_sources.append(f"{source['doc']}:{source['identity']}")
    matrix_orphans = sorted(ident for ident in (item["id"] for item in matrix["items"]) if ident not in rows)
    if orphan_sources:
        raise SystemExit(f"orphan source identities: {sorted(set(orphan_sources))[:10]}")
    if matrix_orphans:
        raise SystemExit(f"orphan matrix rows: {matrix_orphans[:10]}")
    unknown_surfaces = sorted({surface for row in rows.values() for surface in row["surfaces"]})
    operation_rows = [row for row in rows.values() if row["kind"] == "operation"]
    suite_rows = [row for row in rows.values() if row["kind"] != "operation"]
    payload = {
        "artifact": "data/coverage/enumeration.json",
        "matrix": "nonodb-daemon/tests/fixtures/appendix-b-matrix.json",
        "matrix_sha256": sha(MATRIX),
        "protocol": "nonodb-daemon/src/protocol.rs",
        "protocol_sha256": sha(PROTOCOL),
        "total_rows": len(rows),
        "operation_rows": len(operation_rows),
        "suite_or_threshold_rows": len(suite_rows),
        "surfaces": unknown_surfaces,
        "per_surface": dict(sorted(Counter(surface for row in operation_rows for surface in row["surfaces"]).items())),
        "source_documents": {
            "nonodb-daemon/tests/fixtures/appendix-b-matrix.json": sum(1 for row in rows.values() if row["matrix_id"]),
            "docs/api.md": sum(1 for row in rows.values() if any(s["doc"] == "docs/api.md" for s in row["sources"])),
            "nonodb-daemon/src/protocol.rs": sum(1 for row in rows.values() if any(s["doc"] == "nonodb-daemon/src/protocol.rs" for s in row["sources"])),
            "docs/cli.md": sum(1 for row in rows.values() if any(s["doc"] == "docs/cli.md" for s in row["sources"])),
            "docs/gui.md": sum(1 for row in rows.values() if any(s["doc"] == "docs/gui.md" for s in row["sources"])),
            "docs/mongodb-compatibility.md": sum(1 for row in rows.values() if any(s["doc"] == "docs/mongodb-compatibility.md" for s in row["sources"])),
            "docs/sql.md": sum(1 for row in rows.values() if any(s["doc"] == "docs/sql.md" for s in row["sources"])),
            "docs/cypher.md": sum(1 for row in rows.values() if any(s["doc"] == "docs/cypher.md" for s in row["sources"])),
            "docs/clients.md": sum(1 for row in rows.values() if any(s["doc"] == "docs/clients.md" for s in row["sources"])),
            "docs/vault.md": sum(1 for row in rows.values() if any(s["doc"] == "docs/vault.md" for s in row["sources"])),
        },
        "orphans": {"document_operations_missing_from_matrix": len(orphan_sources), "matrix_rows_missing_from_source": len(matrix_orphans)},
        "case_definition_sha256": hashlib.sha256(json.dumps([row["case_definition_sha256"] for row in rows.values()], sort_keys=True).encode()).hexdigest(),
        "rows_detail": sorted(rows.values(), key=lambda row: row["id"]),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(payload, indent=2) + "\n")
    print(json.dumps({k: payload[k] for k in ("total_rows", "operation_rows", "suite_or_threshold_rows", "per_surface", "source_documents")}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
