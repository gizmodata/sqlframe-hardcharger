# CLAUDE.md: sqlframe-hardcharger

The Hardcharger™ backend for [SQLFrame](https://github.com/eakmanrq/sqlframe) (PySpark DataFrame
API on SQL engines), ported from gizmodata/sqlframe-gizmosql. A release tag is pushed only with
Philip's go-ahead. Hardcharger work stays here, not in the sqlframe-gizmosql repository.

## Architecture

- **Driver**: `adbc-driver-hardcharger` >= 2.7.2 (gizmodata/hardcharger-adbc; CI builds its release commit):
  `hardcharger://` URIs (HTTPS, port 31337), Chargewire over HTTP. `connect.py` wraps its DB-API
  connection: `HardchargerConnection(**connect_kwargs)` takes `dbapi.connect()`'s keyword
  arguments; `HardchargerAdbcCursor` proxies an explicit list of cursor methods (add a method
  there to reach it through the session).
- **Session** (`session.py`): `HardchargerSession`, a process-wide singleton
  (`_BaseSession._instance`) as in every SQLFrame backend: `getOrCreate()` returns the first
  session until `.stop()`. The builder takes `hardcharger.<name>` keys, `<name>` in
  `CONNECT_OPTIONS` (the driver's `connect()` arguments); unknown `hardcharger.*` keys raise.
- **Execution dialect** (`dialect.py`): the `duckdb` sqlglot dialect, with this session's
  instance given a generator that writes DuckDB 2.0's `LAMBDA x : ...` (2.0 refuses `x -> ...`).
  It must stay the DuckDB dialect *type*: sqlframe looks engines and functions up by it.
- **Rows** come from Arrow (`to_pylist`), not DuckDB's Python client: `_to_value` turns MAPs
  (lists of 2-tuples) into dicts and `MonthDayNano` intervals into timedeltas, matching what
  sqlframe's DuckDB backend sees.
- **activate()** (`activate.py`) maps `pyspark.sql` to this package; `SparkSession` *is*
  `HardchargerSession`. Builders created after `activate()` start from its config.

## Bulk ingest and client-local reads

- `ingest()` re-batches a Table to ~8 MiB batches and calls `adbc_ingest()` on a dedicated
  cursor. An ingest is one transaction (Chargewire), so there is no staging or size-limit retry
  (sqlframe-gizmosql needed both for gRPC's 16 MiB messages). The driver uploads 2+ batches over
  up to 8 connections (`hardcharger.ingest.parts`), so rows land unordered unless
  `ingest_parts=1`. Client-local reads pass 1 by default (Spark keeps file order).
- `_dataframe_over_table()` DESCRIBEs the table, registers its columns and selects them by name;
  a lazy `SELECT *` breaks `createOrReplaceTempView()`. `_add_table_matching_depth()` registers
  at the catalog's nesting depth (sqlglot fixes it from the first registration and refuses other
  depths) and replaces a stale schema.
- JSON: `json_schema.py` infers Spark-style while the raw documents stream into a `_raw` temp
  table; `CREATE TEMP TABLE ... AS SELECT from_json("json", '<structure>').*` expands them. Keep
  `from_json` (lenient); `CAST(json AS STRUCT(...))` errors on a missing key. JSON reads must
  stream, never accumulate documents.
- JSON inference must stay linear in the number of documents below the top level: an object
  whose keys are data folds to a MAP. While inferring, only DuckDB's appearance path applies
  (over `mapInferenceThreshold` keys in under 10% of the non-empty objects; `_should_fold`), which
  bounds the running schema; the agreeing-values path is decided once on the whole input
  (`finalize_maps`, never the top level, and only for keys in under half of the objects, so wide
  records stay structs as in Spark). Merges update the running schema in place; every object is
  counted (no shortcut for equal structs).
  One sparse or `{}` object must never fold a struct, and document order must not matter. With
  the threshold off the schema must equal PySpark's (`""` is a null, `{}`-only fields drop).
- `clientSideWrite` must never delete what it didn't make: overwrite replaces only folders of
  regular Parquet part files, swaps via set-aside-and-restore, and every check runs before any
  work. `saveAsTable(path=...)` checks the file write first and evaluates the DataFrame once.
- In `session.sql()` strings, quote identifiers with backticks (the input dialect is Spark).

## Tests

- `tests/unit`: no server. Don't construct a real `HardchargerSession` there (singleton leaks).
- Everything else is live: `tests/hardcharger_server.py` starts `hardcharger-server` from
  `SQLFRAME_HARDCHARGER_TEST_SERVER_BINARY` on free 127.0.0.1 ports (TLS with a throwaway CA,
  optional client certificates, certificate sign-in), with a clean environment. Without the
  binary the tests FAIL; never make them skip. Test variables are `SQLFRAME_HARDCHARGER_TEST_*`.
- `tests/sqlframe_suite/upstream` is SQLFrame's engine suite, vendored by
  `scripts/vendor_sqlframe_suite.py` (mechanical rewrites only; don't edit, re-run the script).
  `compat.py` binds its DuckDB names to the Hardcharger classes. The `sqlframe` floor in
  `pyproject.toml` is the release the suite is vendored from: CI's lowest-dependencies job runs
  the suite at the floor. `KNOWN_FAILURES` in that
  conftest are strict xfails with the exception they must raise; each needs a reason outside
  this package.
- On macOS the live tests also run against the macOS `hardcharger-server` binary (the installer
  puts it in `~/.hardcharger/bin`); CI runs them on Linux.
- `scripts/run_readme_examples.py` runs every ```python block of the README against a server on
  port 31337 (user `hardcharger`, password `change-me`, CA trusted via `SSL_CERT_FILE`).

## Releases

Version in `pyproject.toml` only; CHANGELOG in Keep-a-Changelog form. `release.yml` runs on `v*`
tags: the full CI (`workflow_call`, `secrets: inherit`), then the sdist and wheel (refused while
PyPI lacks the `adbc-driver-hardcharger` floor), the `release` environment (it only limits which
refs may deploy: no reviewer; the pushed tag plus the green gate is the go-ahead), PyPI through
trusted publishing (the `pypi` environment, no token), and a GitHub Release with the
tag's CHANGELOG section. After a release, check `https://pypi.org/pypi/sqlframe-hardcharger/json`.

## Code style

Keyword arguments at call sites wherever the callee accepts them, including third-party calls.
