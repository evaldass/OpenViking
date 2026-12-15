# Community pgvector native plan contracts

Run `pytest -q tests/storage/test_pgvector_adapter.py` with `OV_PGVECTOR_TEST_DSN`
pointing at an isolated database with community vector 0.8.2 already installed.
Use PostgreSQL 16, 17 and 18 with stock planner settings. The test role needs
schema creation privileges for its objects, not superuser. The separate DML
role tests require permission to create roles. Both shared and split pools
exercise the following contracts:

- Capture the real native dense statement and parameters, including `ORDER BY
  vector <=> %s::vector, id LIMIT %s OFFSET %s`. Explain it with ANALYZE on
  25,000 analyzed nonzero rows and the adapter's search parameters. No planner
  switches. The former three-row synthetic forced plan conflated index
  availability with support for ordering by distance **and** ID.
- Community PG16 sorts rather than scanning the HNSW index on this fixture.
  Require the sort and exact page equality against an exhaustive materialized
  query. Budget for scanning and sorting; do not assume ANN latency here.
  PG17/18 must execute the named HNSW index scan on the actual statement.
- On **all** three versions require HNSW for the distance-only diagnostic and
  the ranked candidate query. Neither is evidence for the native two-key
  plan. Never remove the production tie-breaker to make an index test pass.
- Check known eligible IDs across tied pages, a partial page and an empty page,
  excluding closer wrong-account, wrong-tag and sibling-path records.
  Dropping the physical index must independently fail the adapter query with
  `FailedPreconditionError`, even when the planner would sort.

These are fixture assertions, not a guarantee of exact ANN recall, scan choice
for arbitrary filters, or compatibility with enhanced/custom extensions.
