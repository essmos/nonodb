#!/usr/bin/env python3
"""CLI help and discoverability checks that do not need a daemon."""
import os
import subprocess
import sys

CLI = os.environ.get("NONODB_CLI", "nonodb-cli")


def run(*args):
    return subprocess.run([CLI, *args], capture_output=True, text=True)


def main():
    version = run("--help")
    assert version.returncode == 0, version.stderr
    assert "nonodb-cli <command>" in version.stdout, version.stdout
    assert "help --search" in version.stdout, version.stdout

    by_help = run("help", "create-collection")
    by_flag = run("create-collection", "--help")
    assert by_help.returncode == 0 and by_flag.returncode == 0, by_help.stderr
    assert by_help.stdout == by_flag.stdout, (by_help.stdout, by_flag.stdout)
    for option in (
        "--profile",
        "--time-field",
        "--meta-field",
        "--granularity",
        "--compression",
        "--expire-after",
        "--ttl",
    ):
        assert option in by_help.stdout, (option, by_help.stdout)
    assert "example" in by_help.stdout.lower(), by_help.stdout

    search = run("help", "--search", "ttl")
    assert search.returncode == 0, search.stderr
    assert "create-collection" in search.stdout, search.stdout
    assert "get-collection-timeseries" in search.stdout, search.stdout

    docs_index = run("docs")
    assert docs_index.returncode == 0, docs_index.stderr
    assert "docs/api.md" in docs_index.stdout, docs_index.stdout
    assert "CHANGELOG" not in docs_index.stdout, docs_index.stdout

    docs_search = run("docs", "ttl")
    assert docs_search.returncode == 0, docs_search.stderr
    assert "docs/api.md" in docs_search.stdout, docs_search.stdout
    assert "Document TTL" in docs_search.stdout, docs_search.stdout

    help_docs = run("help", "--search", "aggregate")
    assert help_docs.returncode == 0, help_docs.stderr
    assert "docs/api.md" in help_docs.stdout, help_docs.stdout

    missing = run("help", "not-a-command")
    assert missing.returncode != 0, missing.stdout
    assert "unknown command" in missing.stderr, missing.stderr

    print("cli help/search: ok")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as exc:
        print(f"cli help/search failed: {exc}", file=sys.stderr)
        raise SystemExit(1)
