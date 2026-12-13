# Implementation backlog

This file tracks remaining engineering work only. Completed implementation
history lives in [CHANGELOG.md](CHANGELOG.md); user-facing capabilities and
deliberate limitations are documented in [docs/roadmap.md](docs/roadmap.md).

## P1 — niski nakład, warto

- [ ] Add a graph traversal and Neo4j benchmark section to the project website /
      landing page, linking `docs/graph.md` and `docs/graph-benchmark.md`.

## P2 — vault follow-ups

- [ ] Consider optional encrypted field names for deployments that need to hide
      document schema as well as field values.

- [ ] Re-encrypt historical revisions during key rotation. Rotation currently
      updates current documents only; old history entries keep the old `kid`.

- [ ] Let authz restrict which `X-NonoDB-Tenant`/`X-NonoDB-Key-Id` pair a principal
      may present; today the key authenticates data but the tenant header is
      not bound to a principal.

- [ ] Add vault awareness to change-event filters and projections. Events
      currently carry the stored document (ciphertext plus `bidx`).
- [ ] Add a KMS/key-provider integration. Keys are supplied per request today.
- [ ] Add a non-secret key fingerprint to rotation diagnostics so operators can
      confirm which `kid` a request used without logging key material.
- [ ] Expose `encrypted`/`search` per index in `list_indexes`, and warn when a
      policy-declared indexed field has no matching index definition.
- [ ] Replace the current `casefold` normalization with full Unicode case
      folding and add locale-sensitive tests.
- [ ] Support computed `$project` expressions over decrypted vault fields;
      inclusion/exclusion works today, `"alias": "$encrypted_field"` does not.
- [ ] Add a first-class CLI command for `rotate_vault_key`; it is an HTTP
      operation today because the CLI does not send vault headers.
- [ ] Audit write-request deserialization with `deny_unknown_fields` (or an
      explicit warning) so a typo such as `dryrun` is rejected instead of
      silently ignored.

## P2 — follow-ups after v0.38.0

- [ ] Add a streaming HTTP/NDJSON `find` response so large, sorted result sets
      do not need a full in-memory `Vec`; the current guard fails closed with
      `resource_exhausted` above the process memory budget.

- [ ] Add an optional `upsert_many` for callers that want server-side
      match-or-insert without first creating a compound unique index.
- [ ] Extend the stream watch warning to the continuous `/v1/watch` ready frame
      so legacy-id collections are visible there too.

## P2 — stream follow-ups after v0.35.0

- [ ] Add a targeted replication test where a dead letter below
      `committed_seq` is retried and then the primary fails before replay; the
      retry is currently best-effort at-least-once.
- [ ] Add a direct replication assertion for `prune_stream` changing
      `truncated_below` on a group that already exists before the prune.
