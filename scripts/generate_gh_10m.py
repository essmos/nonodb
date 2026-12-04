#!/usr/bin/env python3
"""Normalize GH Archive events into one stable, nested JSON document shape.

The output is a gzip-compressed JSONL file used for the 10M smoke test. The
generator streams hourly GH Archive files, so it never keeps the raw corpus on
disk and never materializes the dataset in memory.
"""

from __future__ import annotations

import argparse
import gzip
import io
import json
import os
import sys
import time
import urllib.request
import zlib
from datetime import datetime, timezone
from pathlib import Path

COUNTRIES = [
    ("PL", "mazowieckie", "Warsaw", 52.2297, 21.0122, "PLN"),
    ("DE", "berlin", "Berlin", 52.5200, 13.4050, "EUR"),
    ("FR", "ile-de-france", "Paris", 48.8566, 2.3522, "EUR"),
    ("GB", "greater-london", "London", 51.5074, -0.1278, "GBP"),
    ("US", "california", "San Francisco", 37.7749, -122.4194, "USD"),
    ("US", "new-york", "New York", 40.7128, -74.0060, "USD"),
    ("CA", "ontario", "Toronto", 43.6532, -79.3832, "CAD"),
    ("BR", "sao-paulo", "Sao Paulo", -23.5505, -46.6333, "BRL"),
    ("IN", "karnataka", "Bengaluru", 12.9716, 77.5946, "INR"),
    ("JP", "tokyo", "Tokyo", 35.6762, 139.6503, "JPY"),
    ("KR", "seoul", "Seoul", 37.5665, 126.9780, "KRW"),
    ("AU", "new-south-wales", "Sydney", -33.8688, 151.2093, "AUD"),
    ("NL", "north-holland", "Amsterdam", 52.3676, 4.9041, "EUR"),
    ("ES", "madrid", "Madrid", 40.4168, -3.7038, "EUR"),
    ("IT", "lombardy", "Milan", 45.4642, 9.1900, "EUR"),
    ("SE", "stockholm", "Stockholm", 59.3293, 18.0686, "SEK"),
    ("CH", "zurich", "Zurich", 47.3769, 8.5417, "CHF"),
    ("SG", "central", "Singapore", 1.3521, 103.8198, "SGD"),
    ("ZA", "gauteng", "Johannesburg", -26.2041, 28.0473, "ZAR"),
    ("MX", "cdmx", "Mexico City", 19.4326, -99.1332, "MXN"),
]
LANGUAGES = ["Python", "JavaScript", "TypeScript", "Rust", "Go", "Java", "C++", "Ruby", "PHP", "C#", "Kotlin", "Swift"]
SEGMENTS = ["new", "returning", "active", "vip", "churn-risk"]
DEVICES = [("Android", "Chrome"), ("iOS", "Safari"), ("Windows", "Chrome"), ("macOS", "Safari"), ("Linux", "Firefox")]
CAMPAIGNS = [("cmp-email", "email"), ("cmp-search", "search"), ("cmp-social", "social"), ("cmp-direct", "direct"), ("cmp-referral", "referral")]
TAGS = ["backend", "frontend", "api", "cli", "database", "security", "testing", "docs", "infra", "mobile", "web", "data"]


def stable_int(*parts: object) -> int:
    return zlib.crc32("\x1f".join(str(part) for part in parts).encode("utf-8")) & 0xFFFFFFFF


def clean_text(value: object, limit: int) -> str:
    if not isinstance(value, str):
        return ""
    text = " ".join(value.split())
    return text[:limit]


def epoch_ms(value: object) -> int:
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            pass
    return 0


def labels(value: object, limit: int = 5) -> list[str]:
    if not isinstance(value, list):
        return []
    out: list[str] = []
    for item in value:
        if isinstance(item, dict):
            name = item.get("name")
        else:
            name = item
        if isinstance(name, str):
            out.append(name[:40])
        if len(out) >= limit:
            break
    return out


def normalize(raw: dict, ordinal: int) -> dict:
    event_id = str(raw.get("id") or f"ord-{ordinal}")
    actor = raw.get("actor") if isinstance(raw.get("actor"), dict) else {}
    repo = raw.get("repo") if isinstance(raw.get("repo"), dict) else {}
    payload = raw.get("payload") if isinstance(raw.get("payload"), dict) else {}
    event_type = str(raw.get("type") or "UnknownEvent")
    actor_id = actor.get("id") or 0
    repo_id = repo.get("id") or 0
    repo_name = str(repo.get("name") or "unknown/unknown")
    owner = repo_name.split("/", 1)[0] if "/" in repo_name else repo_name

    h_actor = stable_int("actor", actor_id, event_id)
    h_repo = stable_int("repo", repo_id, event_id)
    h_doc = stable_int("doc", event_id)
    country = COUNTRIES[h_actor % len(COUNTRIES)]
    language = LANGUAGES[h_repo % len(LANGUAGES)]
    device = DEVICES[h_doc % len(DEVICES)]
    campaign = CAMPAIGNS[(h_doc >> 3) % len(CAMPAIGNS)]
    tag_pool = [TAGS[(h_doc + i * 7) % len(TAGS)] for i in range(4)]
    tags = list(dict.fromkeys([event_type.removesuffix("Event").lower(), *tag_pool[:3]]))

    commits = []
    raw_commits = payload.get("commits")
    if isinstance(raw_commits, list):
        for commit in raw_commits[:3]:
            if not isinstance(commit, dict):
                continue
            author = commit.get("author") if isinstance(commit.get("author"), dict) else {}
            commits.append({
                "sha": str(commit.get("sha") or "")[:12],
                "message": clean_text(commit.get("message"), 180),
                "author": clean_text(author.get("name"), 80),
            })

    issue = None
    raw_issue = payload.get("issue")
    if isinstance(raw_issue, dict):
        issue = {
            "number": int(raw_issue.get("number") or 0),
            "title": clean_text(raw_issue.get("title"), 200),
            "state": str(raw_issue.get("state") or "unknown"),
            "labels": labels(raw_issue.get("labels")),
            "comments": int(raw_issue.get("comments") or 0),
        }

    pull = None
    raw_pull = payload.get("pull_request")
    if isinstance(raw_pull, dict):
        pull = {
            "number": int(raw_pull.get("number") or 0),
            "title": clean_text(raw_pull.get("title"), 200),
            "state": str(raw_pull.get("state") or "unknown"),
            "merged": bool(raw_pull.get("merged")),
            "additions": int(raw_pull.get("additions") or 0),
            "deletions": int(raw_pull.get("deletions") or 0),
            "changed_files": int(raw_pull.get("changed_files") or 0),
            "labels": labels(raw_pull.get("labels")),
        }

    comment = None
    raw_comment = payload.get("comment")
    if isinstance(raw_comment, dict):
        comment = {
            "body": clean_text(raw_comment.get("body"), 320),
        }

    text_candidates = []
    if commits:
        text_candidates.append(commits[0]["message"])
    if issue and issue["title"]:
        text_candidates.append(issue["title"])
    if pull and pull["title"]:
        text_candidates.append(pull["title"])
    if comment and comment["body"]:
        text_candidates.append(comment["body"])
    if not text_candidates:
        text_candidates.append(f"{repo_name} {event_type}")
    text = clean_text(text_candidates[0], 360)

    qty = 1 + h_doc % 9
    amount = round((h_doc % 2_000_000) / 100.0, 2)
    discount = round(((h_doc >> 5) % 3000) / 10000.0, 4)
    latency = 1 + (h_doc >> 11) % 5000

    status = ["new", "paid", "shipped", "closed"][h_doc % 4]
    region = ["eu", "us", "apac"][h_actor % 3]
    flag = bool((h_doc >> 10) & 1)
    ts_ms = epoch_ms(raw.get("created_at"))

    return {
        "_id": f"gh-{event_id}",
        "tenant": owner[:40],
        # Canonical analytics aliases keep the existing parity harnesses usable
        # while the richer GH-shaped fields remain the primary document body.
        "ts": ts_ms,
        "status": status,
        "region": region,
        "amount": amount,
        "qty": qty,
        "flag": flag,
        "symbol": language,
        "event": {
            "id": event_id,
            "type": event_type,
            "ts": raw.get("created_at") or "",
            "ts_ms": ts_ms,
            "source": "github",
            "public": bool(raw.get("public", True)),
        },
        "actor": {
            "id": int(actor_id or 0),
            "login": str(actor.get("login") or "")[:80],
            "country": country[0],
            "segment": SEGMENTS[h_actor % len(SEGMENTS)],
        },
        "repo": {
            "id": int(repo_id or 0),
            "name": repo_name[:160],
            "owner": owner[:80],
            "language": language,
            "stars": h_repo % 200_000,
            "fork": bool((h_repo >> 9) & 1),
        },
        "payload": {
            "ref": str(payload.get("ref") or "")[:120],
            "size": int(payload.get("size") or 0),
            "distinct_size": int(payload.get("distinct_size") or 0),
            "commits": commits,
            "issue": issue,
            "pull_request": pull,
            "comment": comment,
        },
        "geo": {
            "country": country[0],
            "region": country[1],
            "city": country[2],
            "lat": country[3],
            "lon": country[4],
            "currency": country[5],
        },
        "tags": tags,
        "metrics": {
            "qty": qty,
            "amount": amount,
            "discount": discount,
            "latency_ms": latency,
        },
        "nested": {
            "a": h_doc % 1000,
            "b": f"txt-{h_doc % 500}",
            "device": {"os": device[0], "browser": device[1]},
            "campaign": {"id": campaign[0], "channel": campaign[1]},
        },
        "text": text,
        "flags": {
            "fraud": bool((h_doc >> 17) & 1),
            "gift": bool((h_doc >> 18) & 1),
        },
    }


def hours(start_date: str, count: int):
    dt = datetime.fromisoformat(start_date).replace(tzinfo=timezone.utc)
    for index in range(count):
        current = dt.fromtimestamp(dt.timestamp() + index * 3600, tz=timezone.utc)
        yield current.strftime("%Y-%m-%d-%-H")


def fetch(url: str, retries: int = 3):
    last: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "nonodb-columnar-smoke/1.0"})
            return urllib.request.urlopen(req, timeout=180)
        except Exception as exc:  # noqa: BLE001 - retry network errors
            last = exc
            if attempt + 1 < retries:
                time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"download failed: {url}: {last}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument("--docs", type=int, default=10_000_000)
    parser.add_argument("--start-date", default="2024-01-01")
    parser.add_argument("--hours", type=int, default=96)
    parser.add_argument("--max-hours", type=int, default=120)
    args = parser.parse_args()

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    seen: set[str] = set()
    started = time.time()
    hour_count = 0

    with out.open("wb") as raw_out:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_out, compresslevel=6) as gz:
            for hour in hours(args.start_date, args.max_hours):
                if written >= args.docs or hour_count >= args.max_hours:
                    break
                if hour_count >= args.hours and written >= args.docs:
                    break
                url = f"https://data.gharchive.org/{hour}.json.gz"
                hour_count += 1
                before = written
                response = fetch(url)
                with gzip.GzipFile(fileobj=io.BufferedReader(response, buffer_size=1 << 20), mode="rb") as stream:
                    for line in stream:
                        if written >= args.docs:
                            break
                        try:
                            raw = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(raw, dict):
                            continue
                        doc = normalize(raw, written)
                        doc_id = doc["_id"]
                        if doc_id in seen:
                            continue
                        seen.add(doc_id)
                        gz.write((json.dumps(doc, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
                        written += 1
                elapsed = time.time() - started
                rate = written / elapsed if elapsed else 0
                print(
                    f"{hour}: +{written - before} docs, total={written} "
                    f"({rate:.0f} docs/s, {elapsed:.1f}s)",
                    file=sys.stderr,
                    flush=True,
                )
                if written >= args.docs:
                    break

    elapsed = time.time() - started
    print(
        f"done: {written} docs, {hour_count} hourly files, {elapsed:.1f}s "
        f"({written / elapsed:.0f} docs/s), output={out} "
        f"({out.stat().st_size / (1024**3):.2f} GiB compressed)",
        flush=True,
    )
    return 0 if written > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
