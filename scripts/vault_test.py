#!/usr/bin/env python3
"""Field-level vault: policy, clear indexes, blind indexes, rotation, migration."""

from __future__ import annotations

import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("NONODB_DAEMON", ROOT / "target/debug/nonodb-daemon"))
CLI = Path(os.environ.get("NONODB_CLI", ROOT / "target/debug/nonodb-cli"))


def main() -> int:
    if not BIN.is_file():
        print(f"missing binary: {BIN}; run cargo build", file=sys.stderr)
        return 2
    tmp = Path(tempfile.mkdtemp(prefix="nonodb-vault-fields-"))
    sock = tmp / "nonodb.sock"
    env = os.environ.copy()
    env.update(NONODB_DATA=str(tmp / "data"), NONODB_SOCK=str(sock), NONODB_LOG="warn")
    proc: subprocess.Popen[bytes] | None = None

    def start(path: Path | None = None, socket_path: Path | None = None) -> None:
        nonlocal proc
        selected_sock = socket_path or sock
        selected_data = path or (tmp / "data")
        if selected_sock.exists():
            selected_sock.unlink()
        selected = {**env, "NONODB_DATA": str(selected_data), "NONODB_SOCK": str(selected_sock)}
        proc = subprocess.Popen(
            [str(BIN)], env=selected, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )

    def stop() -> None:
        nonlocal proc
        if proc is None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
        proc = None

    start()
    k1 = base64.b64encode(bytes([7]) * 32).decode()
    k2 = base64.b64encode(bytes([8]) * 32).decode()

    def headers(key: str = k1, kid: str = "acme:v1", tenant: str = "acme") -> dict[str, str]:
        return {
            "X-NonoDB-Tenant": tenant,
            "X-NonoDB-Key-Id": kid,
            "X-NonoDB-Key": key,
        }

    def rotation_headers(
        old_key: str, old_kid: str, new_key: str, new_kid: str, tenant: str = "acme"
    ) -> dict[str, str]:
        return {
            "X-NonoDB-Tenant": tenant,
            "X-NonoDB-Key-Id": f"{old_kid},{new_kid}",
            "X-NonoDB-Key": f"{old_key},{new_key}",
        }

    def call(
        payload: dict,
        hdrs: dict[str, str] | None = None,
        expect: int = 200,
        path: Path | None = None,
    ) -> dict:
        body = json.dumps(payload).encode()
        selected = headers() if hdrs is None else hdrs
        request = (
            "POST /v1/exec HTTP/1.1\r\nHost: localhost\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\nConnection: close\r\n"
        )
        for name, value in selected.items():
            request += f"{name}: {value}\r\n"
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(20)
            conn.connect(str(path or sock))
            conn.sendall(request.encode() + b"\r\n" + body)
            raw = b""
            while chunk := conn.recv(65536):
                raw += chunk
        head, _, data = raw.partition(b"\r\n\r\n")
        status = int(head.split(b" ", 2)[1])
        parsed = json.loads(data)
        if status != expect:
            raise AssertionError((payload, status, parsed))
        return parsed

    def wait_socket(path: Path | None = None) -> None:
        selected_sock = path or sock
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(f"daemon exited with {proc.returncode}")
            if selected_sock.exists():
                try:
                    with socket.socket(socket.AF_UNIX) as conn:
                        conn.settimeout(0.5)
                        conn.connect(str(selected_sock))
                    return
                except OSError:
                    pass
            time.sleep(0.05)
        raise RuntimeError("daemon socket did not appear")

    policy = {
        "key_scope": "tenant",
        "tenant_field": "tenant_id",
        "fields": {
            "tenant_id": {"encrypted": False, "type": "string", "index": True},
            "user_id": {"encrypted": False, "type": "string", "index": True, "unique": True},
            "username": {"encrypted": False, "type": "string", "index": True},
            "score": {"encrypted": False, "type": "int", "index": True},
            "email": {
                "encrypted": True,
                "type": "string",
                "search": "equality",
                "index": True,
                "normalize": "lower",
            },
            "age": {"encrypted": True, "type": "int"},
        },
    }

    try:
        wait_socket()
        policy_file = tmp / "policy.json"
        policy_file.write_text(json.dumps(policy))
        cli_result = subprocess.run(
            [
                str(CLI),
                "create-collection",
                "cli_users",
                "--profile",
                "vault",
                "--encryption-policy",
                str(policy_file),
            ],
            env={**env, "NONODB_SOCK": str(sock)},
            capture_output=True,
            text=True,
        )
        assert cli_result.returncode == 0, cli_result.stdout + cli_result.stderr
        assert "cli_users" in call({"op": "list_collections"})["result"]["collections"]
        for i, invalid in enumerate(
            (
                {k: v for k, v in policy.items() if k != "tenant_field"},
                {**policy, "tenant_field": "missing"},
                {**policy, "tenant_field": "email"},
                {**policy, "tenant_field": ""},
            )
        ):
            response = call(
                {
                    "op": "create_collection",
                    "coll": f"invalid_policy_{i}",
                    "profile": "vault",
                    "encryption": invalid,
                },
                expect=400,
            )
            assert response["error"]["code"] in {
                "invalid_encryption_policy",
                "invalid_query",
            }, response
        call({"op": "create_collection", "coll": "users", "profile": "vault", "encryption": policy})
        described = call({"op": "describe_collection", "coll": "users"})["result"]
        assert described["profile"] == "vault"
        assert described["encryption"]["version"] == 1
        assert described["encryption"]["fields"]["email"]["search"] == "equality"
        assert "kid" not in json.dumps(described)
        assert "_enc" not in json.dumps(described)
        for i, (uid, name, email, score, age) in enumerate(
            [
                ("1", "Alice", "Alice@Example.com", 10, 30),
                ("2", "Bob", "bob@example.com", 20, 40),
                ("3", "Carol", "carol@example.com", 30, 50),
            ]
        ):
            call(
                {
                    "op": "insert",
                    "coll": "users",
                    "doc": {
                        "_id": f"u{i + 1}",
                        "tenant_id": "acme",
                        "user_id": uid,
                        "username": name,
                        "email": email,
                        "score": score,
                        "age": age,
                        "note": f"secret-{i}",
                    },
                }
            )

        # clear-field unique and range/sort/projection
        call(
            {"op": "insert", "coll": "users", "doc": {"_id": "dup", "tenant_id": "acme", "user_id": "1", "username": "Dup"}},
            expect=400,
        )
        found = call(
            {
                "op": "find",
                "coll": "users",
                "filter": {"score": {"$gte": 20}},
                "sort": [["score", -1]],
                "projection": {"username": 1, "email": 1, "_id": 0},
            }
        )["result"]
        assert [row["username"] for row in found] == ["Carol", "Bob"], found
        assert found[0]["email"] == "carol@example.com", found

        # blind-index equality and $in, including normalization
        for filter_ in (
            {"email": "ALICE@example.com"},
            {"email": {"$eq": "alice@example.com"}},
            {"email": {"$in": ["BOB@example.com"]}},
        ):
            rows = call({"op": "find", "coll": "users", "filter": filter_})["result"]
            assert len(rows) == 1, (filter_, rows)

        # compound clear + blind index
        call({"op": "create_index", "coll": "users", "fields": ["tenant_id", "email"], "unique": True})
        rows = call(
            {"op": "find", "coll": "users", "filter": {"tenant_id": "acme", "email": "bob@example.com"}}
        )["result"]
        assert len(rows) == 1, rows

        # compound clear index is selected by the planner
        plan = call(
            {
                "op": "explain",
                "coll": "users",
                "filter": {"tenant_id": "acme", "email": "bob@example.com"},
            }
        )["result"]
        assert plan["index_used"] is True, plan
        assert plan["index"]["fields"] == ["tenant_id", "email"], plan

        # a clear field gets a normal B-tree for equality, $in, range and sort
        for filter_ in (
            {"username": "Bob"},
            {"username": {"$in": ["Bob", "Carol"]}},
            {"score": {"$gt": 10, "$lte": 30}},
        ):
            rows = call({"op": "find", "coll": "users", "filter": filter_})["result"]
            assert rows, (filter_, rows)
        plan = call(
            {"op": "explain", "coll": "users", "filter": {"score": {"$gt": 10}}}
        )["result"]
        assert plan["index_used"] is True and plan["index"]["fields"] == ["score"], plan

        call({"op": "create_index", "coll": "users", "fields": ["tenant_id", "score"]})
        plan = call(
            {
                "op": "explain",
                "coll": "users",
                "filter": {"tenant_id": "acme", "score": {"$gte": 10}},
                "hint": "tenant_id+score",
            }
        )["result"]
        assert plan["index_used"] is True
        assert plan["index"]["fields"] == ["tenant_id", "score"], plan

        # update re-encrypts and moves the blind index
        call(
            {
                "op": "update",
                "coll": "users",
                "filter": {"email": "alice@example.com"},
                "update": {"$set": {"email": "new@example.com", "username": "Alice2"}},
                "multi": False,
            }
        )
        assert not call({"op": "find", "coll": "users", "filter": {"email": "alice@example.com"}})["result"]
        assert call({"op": "find", "coll": "users", "filter": {"email": "new@example.com"}})["result"][0]["username"] == "Alice2"
        assert not call({"op": "find", "coll": "users", "filter": {"username": "Alice"}})["result"]
        assert call({"op": "find", "coll": "users", "filter": {"username": "Alice2"}})["result"]
        plan = call(
            {
                "op": "explain",
                "coll": "users",
                "filter": {"username": "Alice2"},
                "hint": "username",
            }
        )["result"]
        assert plan["index_used"] is True and plan["index"]["fields"] == ["username"], plan

        # $unset removes the ciphertext and blind index
        call({"op": "update", "coll": "users", "filter": {"_id": "u2"}, "update": {"$unset": {"email": ""}}, "multi": False})
        assert not call({"op": "find", "coll": "users", "filter": {"email": "bob@example.com"}})["result"]

        # aggregate and unsupported encrypted operations
        rows = call(
            {"op": "aggregate", "coll": "users", "pipeline": [{"$group": {"_id": "$username", "n": {"$sum": 1}}}]}
        )["result"]["results"]
        assert len(rows) >= 2, rows
        for payload in (
            {"op": "aggregate", "coll": "users", "pipeline": [{"$group": {"_id": "$email", "n": {"$sum": 1}}}]},
            {"op": "aggregate", "coll": "users", "pipeline": [{"$project": {"e": "$email"}}]},
            {"op": "find", "coll": "users", "filter": {"age": {"$gt": 20}}},
            {"op": "find", "coll": "users", "filter": {"email": {"$regex": "@example"}}},
            {"op": "find", "coll": "users", "filter": {"tenant_id": "acme"}, "sort": [["email", 1]]},
            {"op": "count", "coll": "users", "filter": {"age": {"$gte": 18}}},
            {"op": "update", "coll": "users", "filter": {"age": {"$gt": 20}}, "update": {"$set": {"username": "Nope"}}, "multi": True},
            {"op": "delete_many", "coll": "users", "filter": {"age": {"$gt": 20}}},
            {"op": "search", "coll": "users", "field": "email", "query": "example"},
            {"op": "fuzzy", "coll": "users", "field": "email", "query": "example"},
            {"op": "vector_search", "coll": "users", "field": "email", "vector": [0.1, 0.2]},
            {"op": "find", "coll": "users", "filter": {"$expr": {"$eq": ["$email", "alice@example.com"]}}},
            {"op": "aggregate", "coll": "users", "pipeline": [{"$facet": {"x": [{"$match": {"email": {"$gt": "b"}}}]}}]},
            {"op": "aggregate", "coll": "users", "pipeline": [{"$sortByCount": "$email"}]},
            {"op": "aggregate", "coll": "users", "pipeline": [{"$bucket": {"groupBy": "$age", "boundaries": [0, 20, 40]}}]},
            {"op": "aggregate", "coll": "users", "pipeline": [{"$setWindowFields": {"partitionBy": "$email", "output": {"n": {"$sum": 1}}}}]},
        ):
            response = call(payload, expect=400)
            assert response["error"]["code"] in (
                "unsupported_encrypted_operation",
                "encrypted_field_not_searchable",
            ), (payload, response)

        # wrong key is rejected by AAD when the document is read directly
        call({"op": "find", "coll": "users", "filter": {"_id": "u3"}}, headers(k2, "acme:v2"), expect=400)

        # count, update, delete_many, aggregate and projection on a field vault
        call(
            {
                "op": "insert",
                "coll": "users",
                "doc": {
                    "_id": "u4",
                    "tenant_id": "acme",
                    "user_id": "4",
                    "username": "Delete",
                    "email": "delete@example.com",
                    "score": 40,
                    "age": 60,
                },
            }
        )
        assert call({"op": "count", "coll": "users", "filter": {"email": "delete@example.com"}})["result"]["count"] == 1
        call(
            {
                "op": "update",
                "coll": "users",
                "filter": {"email": "delete@example.com"},
                "update": {"$set": {"score": 41}},
                "multi": False,
            }
        )
        assert call({"op": "find", "coll": "users", "filter": {"email": "delete@example.com"}})["result"][0]["score"] == 41
        projected = call(
            {
                "op": "find",
                "coll": "users",
                "filter": {"email": "delete@example.com"},
                "projection": {"email": 1, "_id": 0},
            }
        )["result"]
        assert projected == [{"email": "delete@example.com"}], projected
        aggregate_rows = call(
            {
                "op": "aggregate",
                "coll": "users",
                "pipeline": [
                    {"$match": {"email": "carol@example.com"}},
                    {"$project": {"_id": 0, "username": 1, "email": 1}},
                ],
            }
        )["result"]["results"]
        assert aggregate_rows == [{"username": "Carol", "email": "carol@example.com"}], aggregate_rows
        call(
            {"op": "delete_many", "coll": "users", "filter": {"email": "delete@example.com"}}
        )
        assert call({"op": "count", "coll": "users", "filter": {"email": "delete@example.com"}})["result"]["count"] == 0

        # unique and compound blind indexes, plus per-field normalization
        identity_policy = {
            "key_scope": "tenant",
            "tenant_field": "tenant_id",
            "fields": {
                "tenant_id": {"encrypted": False, "type": "string", "index": True},
                "email": {
                    "encrypted": True,
                    "type": "string",
                    "index": True,
                    "unique": True,
                    "search": "equality",
                    "normalize": "lower",
                },
                "handle": {
                    "encrypted": True,
                    "type": "string",
                    "index": True,
                    "search": "equality",
                    "normalize": "lower",
                },
                "code": {
                    "encrypted": True,
                    "type": "string",
                    "index": True,
                    "search": "equality",
                    "normalize": "trim",
                },
            },
        }
        call(
            {
                "op": "create_collection",
                "coll": "identities",
                "profile": "vault",
                "encryption": identity_policy,
            }
        )
        for i, (email, handle, code) in enumerate(
            [
                ("Ada@Example.com", "ada", "  ALPHA "),
                ("grace@example.com", "grace", "BETA"),
            ]
        ):
            call(
                {
                    "op": "insert",
                    "coll": "identities",
                    "doc": {
                        "_id": f"i{i + 1}",
                        "tenant_id": "acme",
                        "email": email,
                        "handle": handle,
                        "code": code,
                        "secret": f"identity-secret-{i}",
                    },
                }
            )
        call(
            {
                "op": "insert",
                "coll": "identities",
                "doc": {
                    "_id": "dup-email",
                    "tenant_id": "acme",
                    "email": "ADA@example.com",
                    "handle": "other",
                    "code": "GAMMA",
                },
            },
            expect=400,
        )
        assert call({"op": "find", "coll": "identities", "filter": {"email": {"$in": ["ada@example.com", "GRACE@example.com"]}}})["result"]
        assert call({"op": "find", "coll": "identities", "filter": {"code": "ALPHA"}})["result"]
        assert call({"op": "find", "coll": "identities", "filter": {"code": "  ALPHA "}})["result"]
        assert not call({"op": "find", "coll": "identities", "filter": {"code": "alpha"}})["result"]

        # compound unique on two blind indexes
        call({"op": "create_index", "coll": "identities", "fields": ["email", "handle"], "unique": True})
        call(
            {
                "op": "insert",
                "coll": "identities",
                "doc": {
                    "_id": "dup-combo",
                    "tenant_id": "acme",
                    "email": "ada@example.com",
                    "handle": "ada",
                    "code": "DELTA",
                },
            },
            expect=400,
        )
        # update collision is rejected and the old blind index entry survives
        call(
            {
                "op": "update",
                "coll": "identities",
                "filter": {"_id": "i2"},
                "update": {"$set": {"email": "ada@example.com"}},
                "multi": False,
            },
            expect=400,
        )
        assert call({"op": "find", "coll": "identities", "filter": {"email": "grace@example.com"}})["result"]

        # change events must store the encrypted pre-image, never plaintext
        events = call(
            {
                "op": "set_collection_events",
                "coll": "identities",
                "enabled": True,
                "ops": ["update"],
                "include_before": True,
                "include_after": True,
            }
        )
        assert events.get("ok"), events
        fm = call(
            {
                "op": "find_and_modify",
                "coll": "identities",
                "filter": {"_id": "i1"},
                "update": {"$set": {"email": "event-new@example.com"}},
                "new": True,
            }
        )["result"]
        assert fm["value"]["email"] == "event-new@example.com", fm
        event_rows = call(
            {"op": "find", "coll": "_events", "filter": {"type": "identities.update"}},
            hdrs={},
        )["result"]
        assert event_rows, "field-vault update event was not written"
        before_payload = event_rows[-1]["payload"]["before"]
        assert "email" not in before_payload, before_payload
        assert "_enc" in before_payload, before_payload

        # find_and_modify returns decrypted post-images, including upserts
        fm = call(
            {
                "op": "find_and_modify",
                "coll": "users",
                "filter": {"_id": "fm1"},
                "update": {
                    "$set": {
                        "tenant_id": "acme",
                        "user_id": "fm",
                        "username": "FM",
                        "email": "fm@example.com",
                        "score": 50,
                    }
                },
                "upsert": True,
                "new": True,
            }
        )["result"]
        assert fm["value"]["email"] == "fm@example.com", fm
        assert "_enc" not in json.dumps(fm), fm
        fm = call(
            {
                "op": "find_and_modify",
                "coll": "users",
                "filter": {"_id": "fm1"},
                "update": {"$set": {"username": "FM2"}},
                "new": True,
            }
        )["result"]
        assert fm["value"]["username"] == "FM2" and fm["value"]["email"] == "fm@example.com", fm

        # rotation
        before_rotation = call({"op": "count", "coll": "users", "filter": {}})["result"]["count"]
        dry = call(
            {
                "op": "rotate_vault_key",
                "coll": "users",
                "dry_run": True,
            },
            rotation_headers(k1, "acme:v1", k2, "acme:v2"),
        )["result"]
        assert dry["dry_run"] is True and dry["rotated"] == 0, dry
        assert dry["documents"] == before_rotation, dry
        assert call(
            {"op": "find", "coll": "users", "filter": {"_id": "u3"}}, headers(k1, "acme:v1")
        )["result"]
        call(
            {"op": "find", "coll": "users", "filter": {"_id": "u3"}},
            headers(k2, "acme:v2"),
            expect=400,
        )
        call(
            {"op": "rotate_vault_key", "coll": "users"},
            rotation_headers(k1, "acme:v1", k2, "acme:v2"),
        )
        rows = call(
            {"op": "find", "coll": "users", "filter": {"_id": "u3"}}, headers(k2, "acme:v2")
        )["result"]
        assert rows[0]["username"] == "Carol", rows
        rows = call(
            {"op": "find", "coll": "users", "filter": {"email": "carol@example.com"}},
            headers(k2, "acme:v2"),
        )["result"]
        assert rows and rows[0]["username"] == "Carol", rows
        stale = call(
            {"op": "find", "coll": "users", "filter": {"_id": "u3"}},
            headers(k1, "acme:v1"),
            expect=400,
        )
        assert stale["error"]["code"] == "decryption_failed", stale

        # restart keeps ciphertext, kid and blind indexes usable
        stop()
        start()
        wait_socket()
        rows = call({"op": "find", "coll": "identities", "filter": {"email": "grace@example.com"}})["result"]
        assert rows, rows

        # per-tenant keys and automatic tenant isolation in one collection
        k3 = base64.b64encode(bytes([9]) * 32).decode()
        call({"op": "create_collection", "coll": "orgs", "profile": "vault", "encryption": policy})
        call({"op": "set_collection_history", "coll": "orgs", "max_versions": 10})
        call(
            {
                "op": "insert",
                "coll": "orgs",
                "doc": {
                    "_id": "acme-doc",
                    "tenant_id": "acme",
                    "user_id": "acme-1",
                    "username": "Acme",
                    "email": "acme@example.com",
                },
            }
        )
        call(
            {
                "op": "insert",
                "coll": "orgs",
                "doc": {
                    "_id": "beta-doc",
                    "tenant_id": "beta",
                    "user_id": "beta-1",
                    "username": "Beta",
                    "email": "beta@example.com",
                },
            },
            headers(k3, "beta:v1", "beta"),
        )
        acme_rows = call({"op": "find", "coll": "orgs", "filter": {}})["result"]
        assert [row["_id"] for row in acme_rows] == ["acme-doc"], acme_rows
        beta_rows = call(
            {"op": "find", "coll": "orgs", "filter": {}}, headers(k3, "beta:v1", "beta")
        )["result"]
        assert [row["_id"] for row in beta_rows] == ["beta-doc"], beta_rows
        assert not call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "beta-doc"}}
        )["result"]
        assert not call(
            {"op": "find", "coll": "orgs", "filter": {"email": "beta@example.com"}}
        )["result"]
        assert not call(
            {"op": "find", "coll": "orgs", "filter": {"email": "acme@example.com"}},
            headers(k3, "beta:v1", "beta"),
        )["result"]
        # lookup and history must not bypass tenant isolation or key headers
        for payload in (
            {"op": "lookup", "coll": "orgs", "by": "_id", "values": ["acme-doc"]},
            {"op": "explain_lookup", "coll": "orgs", "by": "_id", "values": ["acme-doc"]},
        ):
            denied = call(payload, headers(k3, "beta:v1", "beta"), expect=400)
            assert denied["error"]["code"] == "unsupported_encrypted_operation", denied
            denied = call(payload, {}, expect=400)
            assert denied["error"]["code"] == "unsupported_encrypted_operation", denied
        # aggregation never sees another tenant, even without a leading $match
        for pipeline, expected in (
            ([{"$group": {"_id": "$username", "n": {"$sum": 1}}}], {"Acme"}),
            ([{"$group": {"_id": "$tenant_id", "n": {"$sum": 1}}}], {"acme"}),
            ([{"$count": "n"}], None),
        ):
            rows = call({"op": "aggregate", "coll": "orgs", "pipeline": pipeline})["result"][
                "results"
            ]
            if expected is not None:
                assert {row["_id"] for row in rows} == expected, (pipeline, rows)
            else:
                assert rows == [{"n": 1}], (pipeline, rows)
        beta_counts = call(
            {"op": "aggregate", "coll": "orgs", "pipeline": [{"$count": "n"}]},
            headers(k3, "beta:v1", "beta"),
        )["result"]["results"]
        assert beta_counts == [{"n": 1}], beta_counts
        for pipeline in (
            [{"$lookup": {"from": "orgs", "pipeline": [], "as": "other"}}],
            [{"$unionWith": {"coll": "orgs", "pipeline": []}}],
            [{"$graphLookup": {"from": "orgs", "startWith": "$_id", "connectFromField": "_id", "connectToField": "_id", "as": "other"}}],
            [{"$out": "orgs_copy"}],
            [{"$facet": {"leak": [{"$lookup": {"from": "orgs", "pipeline": [], "as": "other"}}]}}],
        ):
            denied = call({"op": "aggregate", "coll": "orgs", "pipeline": pipeline}, expect=400)
            assert denied["error"]["code"] == "unsupported_encrypted_operation", (pipeline, denied)
        for batch_ops in (
            [{"op": "history", "coll": "orgs", "id": "acme-doc", "include_docs": True}],
            [{"op": "get_version", "coll": "orgs", "id": "acme-doc", "version": 1}],
            [{"op": "find", "coll": "orgs", "filter": {}}],
        ):
            denied = call({"op": "batch", "ops": batch_ops}, {}, expect=400)
            assert denied["error"]["code"] == "unsupported_encrypted_operation", (batch_ops, denied)
        own_history = call(
            {"op": "history", "coll": "orgs", "id": "acme-doc", "include_docs": True}
        )["result"]["revisions"]
        assert own_history and own_history[0]["doc"]["username"] == "Acme", own_history
        for payload in (
            {"op": "history", "coll": "orgs", "id": "acme-doc", "include_docs": True},
            {"op": "get_version", "coll": "orgs", "id": "acme-doc", "version": own_history[0]["rev"]},
        ):
            for attacker in (headers(k3, "beta:v1", "beta"), {}):
                denied = call(payload, attacker, expect=400)
                assert denied["error"]["code"] in {
                    "decryption_failed",
                    "tenant_mismatch",
                    "vault_key_required",
                }, (payload, attacker, denied)
        wrong_tenant = call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "acme-doc"}},
            headers(k3, "acme:v1", "acme"),
            expect=400,
        )
        assert wrong_tenant["error"]["code"] in {"decryption_failed", "tenant_mismatch"}, wrong_tenant
        call(
            {
                "op": "insert",
                "coll": "orgs",
                "doc": {
                    "_id": "bad-tenant",
                    "tenant_id": "acme",
                    "user_id": "bad-1",
                    "username": "Bad",
                    "email": "bad@example.com",
                },
            },
            headers(k3, "beta:v1", "beta"),
            expect=400,
        )
        k4 = base64.b64encode(bytes([10]) * 32).decode()
        legacy = call(
            {
                "op": "rotate_vault_key",
                "coll": "orgs",
                "old_key_id": "acme:v1",
                "old_key": k1,
            },
            headers(k4, "acme:v3", "acme"),
            expect=400,
        )
        assert legacy["error"]["code"] == "vault_key_required", legacy
        dry_org = call(
            {
                "op": "rotate_vault_key",
                "coll": "orgs",
                "dry_run": True,
            },
            rotation_headers(k1, "acme:v1", k4, "acme:v3"),
        )["result"]
        assert dry_org["dry_run"] is True and dry_org["rotated"] == 0, dry_org
        assert dry_org["documents"] == 1, dry_org
        assert call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "acme-doc"}}
        )["result"]
        assert call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "beta-doc"}},
            headers(k3, "beta:v1", "beta"),
        )["result"]
        rotated_org = call(
            {"op": "rotate_vault_key", "coll": "orgs"},
            rotation_headers(k1, "acme:v1", k4, "acme:v3"),
        )["result"]
        assert rotated_org["rotated"] == 1, rotated_org
        assert call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "acme-doc"}},
            headers(k4, "acme:v3", "acme"),
        )["result"]
        call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "acme-doc"}},
            expect=400,
        )
        assert call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "beta-doc"}},
            headers(k3, "beta:v1", "beta"),
        )["result"]

        # native backup/restore preserves the same invariants
        stop()
        backup = tmp / "native-backup"
        backup_result = subprocess.run(
            [str(CLI), "backup", str(tmp / "data"), str(backup)],
            env={**env, "NONODB_SOCK": str(sock)},
            capture_output=True,
            text=True,
        )
        assert backup_result.returncode == 0, backup_result.stdout + backup_result.stderr
        restored_data = tmp / "native-restored"
        restore_result = subprocess.run(
            [str(CLI), "restore", str(backup), str(restored_data), "--force", "--verify"],
            env={**env, "NONODB_SOCK": str(sock)},
            capture_output=True,
            text=True,
        )
        assert restore_result.returncode == 0, restore_result.stdout + restore_result.stderr
        restored_sock = tmp / "restored.sock"
        start(restored_data, restored_sock)
        wait_socket(restored_sock)
        rows = call(
            {"op": "find", "coll": "identities", "filter": {"email": "grace@example.com"}},
            path=restored_sock,
        )["result"]
        assert rows, rows
        assert call(
            {"op": "find", "coll": "identities", "filter": {"email": "grace@example.com"}},
            path=restored_sock,
        )["result"]
        assert call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "acme-doc"}},
            hdrs=headers(k4, "acme:v3", "acme"),
            path=restored_sock,
        )["result"]
        assert call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "beta-doc"}},
            hdrs=headers(k3, "beta:v1", "beta"),
            path=restored_sock,
        )["result"]
        assert not call(
            {"op": "find", "coll": "orgs", "filter": {"_id": "beta-doc"}},
            path=restored_sock,
        )["result"]
        stop()
        restored_raw = (restored_data / "default" / "data.mdb").read_bytes()
        for needle in (
            b"grace@example.com",
            b"identity-secret-0",
            b"acme@example.com",
            b"beta@example.com",
        ):
            assert needle not in restored_raw, needle

        # no plaintext for encrypted fields anywhere in the main LMDB file
        raw = (tmp / "data" / "default" / "data.mdb").read_bytes()
        needles = (
            b"Alice@Example.com",
            b"bob@example.com",
            b"new@example.com",
            b"carol@example.com",
            b"secret-0",
            b"Ada@Example.com",
            b"grace@example.com",
            b"ALPHA",
            b"identity-secret-0",
            b"event-new@example.com",
            b"acme@example.com",
            b"beta@example.com",
        )
        for needle in needles:
            assert needle not in raw, needle
        for key in (k1, k2, k3, k4):
            assert key.encode() not in raw, "vault key leaked into data.mdb"
        if shutil.which("strings"):
            text = subprocess.run(
                ["strings", str(tmp / "data" / "default" / "data.mdb")],
                check=True,
                capture_output=True,
            ).stdout
            for needle in needles:
                assert needle not in text, needle
            for key in (k1, k2, k3, k4):
                assert key.encode() not in text, "vault key leaked into strings"
    finally:
        stop()
    print("vault_test: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
