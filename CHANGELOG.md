# Changelog

All notable changes to this project are documented in this file. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.4.0] - 2026-11-30

### Added

- **Parquet written on the client:** `df.write.option("clientSideWrite", True).parquet(path)`
  writes the result to the client's file system, laid out as Spark lays it out (a folder of
  `part-00000-<id>-c000.snappy.parquet` files and `_SUCCESS`). The server keeps the result as a
  temporary table and adds up each row's size (as text); the client fetches row ranges of about
  128 MB of that estimate at a time, in order, so its memory stays bounded whatever the row
  sizes (within a few times that for lists of numbers; the server's own result batches are
  counted in rows, 122,880 by default, which for 100 KB rows is gigabytes). Everything is checked before anything runs. Files are written to a
  staging folder and moved into place at the end: an overwrite sets the old folder aside and puts
  it back if anything fails (Ctrl-C included); an append moves all of its files in or none.
  Overwrite replaces only a folder of Parquet part files (and `.DS_Store`, `_metadata` and the
  like); it refuses a symbolic link, a plain file, a sub-folder or any other file. Modes `error`
  (also `errorifexists`, `default`), `ignore`, `overwrite`, `append`; options `compression`
  (`snappy`, `zstd`, `gzip`, `lz4`, `brotli`, `none`, named in the file as Spark does) and
  `maxRecordsPerFile`. `~` is the home folder and `file://` a local path; other URLs are refused.
  Without the option, the server writes the file as before.
- **`saveAsTable()` with a path,** as Spark has it: `df.write.format("parquet").option("path", p)
  .saveAsTable(t)` saves the table and writes the files to `p` (on the client with
  `clientSideWrite`). SQLFrame silently ignored the format and path there, so the files that line
  promised were never written. The file write is checked before the table changes (an existing
  path in mode `error` too, also for files the server writes), the DataFrame is evaluated once
  (the table and the files hold the same rows), the files are written before the table changes
  and moved into place after it, and `mode("ignore")` with an existing table writes nothing.
- `spark.read.schema(schema)`, as in Spark. A `schema=` given to `json()`, `csv()` or `load()`
  still takes precedence; an empty schema is refused rather than taken as "infer".
- `StructType.fromJson()` (and `StructField`, `ArrayType`, `MapType`) read PySpark's JSON form of a
  schema (`df.schema.json()`), with or without a top-level `"type"`, as PySpark does; `void` reads
  as a string. They are added to SQLFrame's own type classes, so `isinstance(df.schema, StructType)`
  still holds. (SQLFrame's types have no `.json()` to write that form.)
- `F.map_values()` and `F.map_entries()`, which SQLFrame doesn't offer on DuckDB, though DuckDB
  has both with Spark's result shapes; type stubs for them and `F.map_keys()`.

### Changed

- **Objects keyed by ids are inferred as MAPs.** Spark's inference unions every key it ever sees;
  an object whose keys are data (ids or dates, a different set in each document, as in many
  MongoDB exports) made that a struct with a field per key, millions of them. Such an object is now
  inferred as `MAP(VARCHAR, <value type>)` by DuckDB's rule for `read_json`, with one deliberate
  difference: more than `mapInferenceThreshold` (default 200) distinct keys, and either each key
  appears on average in fewer than 10% of the non-empty objects seen there (decided while
  inferring, which keeps the running schema small), or the values all merge into one type without
  a conflict (nulls, `""` and integers next to floats agree; decided once on the whole input) and
  the keys appear in fewer than half of the objects, or the object was seen once. So id-keyed data
  is a MAP as soon as more than 200 keys have been seen, while a wide record, whose keys are in
  nearly every object, stays a struct as in Spark even when all its fields share one type (DuckDB
  would make that a MAP). Every object is counted, so empty objects change nothing and a few sparse
  records don't fold a wide one; the under-10% part is decided as the documents are read, so an
  unusual order (many sparse objects before the full ones) can still give a MAP. The top level
  always gives one column per key. `.option("mapInferenceThreshold", None)` gives Spark's
  struct-per-key schema back. With the option off, the inferred schema equals PySpark 4.3's on a
  differential fuzz of 400 files (800 comparisons), empty strings and empty objects included,
  except where nested keys differ only in case (`a` and `A`): a DuckDB struct can't hold both, so
  that object stays JSON text (the read used to fail).
- Requires SQLFrame 4.11.1 or newer, below 4.12 (was 4.9.0, uncapped), sqlglot 30.35.0 (was
  30.22.0), `adbc-driver-hardcharger` 2.7.2 (was 2.7.0; CI builds the driver from its v2.7.2
  release commit), pyarrow 26.0.1 and, for the `pandas` extra, pandas 3.1.1. SQLFrame 4.11.0 and
  4.11.1 came out on 2026-11-30 and allow sqlglot up to 30.35, so a fresh install got versions no
  release had been tested with; the cap keeps the next SQLFrame minor out until it is tested.
  SQLFrame's engine suite is vendored again, from v4.11.1.
- CI runs on Arm runners (`ubuntu-24.04-arm`), and the lowest-versions job fails unless every
  dependency installed at exactly its floor.

### Fixed

- **`spark.read.json()` no longer takes hours on objects keyed by ids.** Inference copied the whole
  growing schema for every document, so an object keyed by ids made it quadratic: 10 GB of patient
  forms (62,481 documents with 90 unique keys each) took 4.5 hours, long enough for the access
  token to expire before the next statement. With such objects inferred as MAPs (above) the same
  10 GB loads in minutes: inference runs at a steady 3.4 ms per document (about 3.5 minutes for
  the 62,481), and the whole read took 5 to 8 minutes on an M-series Mac shared with other heavy
  work (load average around 100). The client peaked at 0.6 GB for the load plus a client-side
  Parquet write of the result. (Ids used as top-level keys
  still grow the schema, as they would in Spark: every top-level key is a column.)
- **Empty strings and empty objects infer as Spark infers them:** `""` is a null (so a field that
  is `""` in some documents and a number in others is a number, and `""` reads as NULL), and a
  field that is only ever `{}` is dropped. The `{}` field used to fail the whole read ("Empty
  object in JSON structure").
- **A `StructType` schema keeps every field, whatever its name.** Nested fields named `$oid`,
  `$date` or `@type` were silently dropped, and a hyphen, dot, space or reserved word emptied the
  struct inside a MAP or failed the read: the schema was flattened to a type string and parsed
  again. It is now walked as it is, and field names are quoted wherever they become DuckDB type
  names (also for DDL-string schemas).
- `F.size()` of a MAP failed with a Binder Error (`array_length(MAP(...))`); it now writes
  `CAST(CARDINALITY(x) AS BIGINT)`, which counts the entries of a map and the elements of an
  array, signed as before.
- A field named `""` is dropped (as Spark does) instead of failing the read, nested keys that
  differ only in case keep that object as JSON text instead of failing the read, and a file whose
  every top-level field is only ever `{}` gives a DataFrame with no columns.
- A server-side write's `partitionBy` is written as DuckDB's `PARTITION_BY (...)`.
- The server-side write (`df.write.parquet(path)` without `clientSideWrite`) pasted the path into
  `COPY ... TO '<path>'` unquoted: a path with `'` failed, and a crafted one could run another
  statement. Paths and option values are quoted now, and option names must be plain words.
- A MAP that the nesting budget (`maxNestedFields`) folded to JSON is logged as folded, not as a
  MAP.

## [2.3.0] - 2026-11-20

### Changed

- Requires `adbc-driver-hardcharger` 2.7.0 or newer (was 2.3.0), and uses its option names, which
  follow the ADBC driver style guide: ordered bulk loads set `hardcharger.ingest.parts` (was
  `adbc.chargewire.ingest.parts`), from the driver's `StatementOptions`, so the driver prints no
  deprecation line. The README says which names `hardcharger.db_kwargs` takes: the driver's
  option names, which are not the builder's `hardcharger.<name>` keys. CI builds the driver at
  v2.7.0 (was v2.3.0).

## [2.2.0] - 2026-11-05

### Fixed

- `session.sql()` takes every argument SQLFrame 4.10's does: SQL parameters (`args={"x": 1}` for
  `:x`, a list for `?`, also as the second positional argument) and keyword format fields
  (`session.sql("SELECT * FROM {df}", df=df)`). With SQLFrame 4.10 they raised `TypeError`
  ("unexpected keyword argument 'args'"), because this package's `sql()` (which registers tables
  SQLFrame doesn't know yet and retries) didn't pass them on.

### Changed

- Require `adbc-driver-hardcharger` 2.3.0 (was 2.1.0); CI tests the driver built from its v2.3.0
  release commit. It brings:
  - **A replacement session keeps the connection's settings and tags.** When the server lost a
    session (an idle eviction, `session_ended` with `token_expired` or `idle_in_transaction`), the
    session the driver opened in its place had none of the `hardcharger.settings` or the session
    and query tags (`query_timeout` went from 12 to 0). The driver now sets them up in every
    session it opens for the connection.
  - **Waiting for a resuming server.** While a stopped GizmoData Cloud cluster starts again
    because a client connected, the driver waits and retries (`server_resuming`, up to 600 s by
    default; set `adbc.hardcharger.resume_timeout` through `hardcharger.db_kwargs`, `0` to fail
    at once).

## [2.1.1] - 2026-10-29

### Fixed

- A DataFrame from `spark.read.csv()` or `spark.read.parquet()` of client-local files, or from
  `session.ingest()`, shows its columns as the data spells them (`UPPER_NAME`, `MixedCase`), as
  SQLFrame's own DuckDB backend does; they were lower-cased. Referring to a column stays
  case-insensitive.

### Changed

- Require `sqlframe` 4.9.0 (was 4.5.0). SQLFrame's engine suite is now vendored from 4.9.0 and runs
  against Hardcharger 2.3.0, so the lowest-dependencies CI job tests the floor with the suite
  written for it.

## [2.1.0] - 2026-10-29

### Changed

- sqlframe-hardcharger now uses the Chargewire protocol and drivers, the new name of the protocol
  `adbc-driver-hardcharger` speaks; statement options are `adbc.chargewire.*`. It still works with
  Hardcharger servers released before the rename.
- Require `adbc-driver-hardcharger` 2.1.0, the first driver release that speaks Chargewire (and
  takes `adbc.chargewire.*` options); CI tests the driver built from its v2.1.0 release commit,
  against Hardcharger 2.3.0.

## [2.0.1] - 2026-10-22

### Documentation

- Add a total PyPI downloads badge to the README and PyPI description.
- Fix the banner and footer logos on PyPI with absolute image URLs, and make repository file links absolute.

## [2.0.0] - 2026-10-21

### Changed
- Require the released Hardcharger ADBC 2.0.0 driver and test the final driver implementation.

The first release. Its version follows the Hardcharger server's (2.0.0); 0.1.0 below was built but
never published.

### Changed

- `release.yml` publishes to PyPI through trusted publishing (the `pypi` environment, after an
  approval on the `release` environment) before creating the GitHub Release. The build refuses
  to go on while the `adbc-driver-hardcharger` floor in `pyproject.toml` is not on PyPI, and
  checks that the wheel depends on the driver by that plain floor, never by CI's git pin.
- The repository's public files: NOTICE (naming sqlframe-gizmosql as the origin),
  CONTRIBUTING.md with the Developer Certificate of Origin sign-off, SECURITY.md,
  CODE_OF_CONDUCT.md, and the LICENSE copyright line.

- Browser sign-in (`hardcharger.auth_type` = `external`) runs on the server's own port (Chargewire
  protocol 1.0.0, spec §4.3): the `hardcharger.oauth_url` and `hardcharger.oauth_port` options are
  gone, with `adbc-driver-hardcharger`'s. `oauth_timeout` and `open_browser` stay.
- The driver is built from hardcharger-adbc `13f4eb4` (Chargewire 1.0.0, on chargewire-adbc `a81c326`;
  was `9a087be`), tested against `hardcharger-server` 2.0.0-rc.1. SQL errors from it are
  `ProgrammingError`, not `InternalError`; a plain-HTTP server reached with TLS says so.
- The live tests start browser sign-in servers with `--oauth-base-url`; the mock identity
  provider has an authorization endpoint (PKCE S256, nonce, one-time codes) and the stand-in
  browser follows its redirect, as a browser does.
- `test_array_distinct` from SQLFrame's suite is marked platform-dependent: DuckDB 2.0's
  `list_distinct` returns elements in hash order, which differs between macOS and Linux.

### Documentation

- The README banner is the new Hardcharger™ logo, the bull mascot lockup in a light and a dark
  version that follows the reader's color scheme, in place of the GizmoData banner card.

## [0.1.0] - 2026-10-19

The Hardcharger™ port of sqlframe-gizmosql 1.6.1: the same PySpark DataFrame API on
Hardcharger, GizmoData™'s DuckDB 2.0 server, through `adbc-driver-hardcharger` and the Chargewire
SQL protocol.

### Added

- `HardchargerSession`, `HardchargerDataFrame` and the rest of the SQLFrame backend, and
  `activate()` for unchanged `from pyspark.sql import ...` code.
- Connections through `adbc-driver-hardcharger`: `hardcharger://` URIs (TLS on by default, port
  31337), and every `connect()` argument as a `hardcharger.<name>` builder key or `activate()`
  keyword: password, access token, client certificate (`auth_type="client_certificate"`, mutual
  TLS) and browser (`auth_type="external"`, OAuth/SSO) sign-in, `tls_root_certs`, session and
  query tags, session settings, and raw ADBC options (`db_kwargs`, `conn_kwargs`).
- `session.ingest()` (ADBC bulk ingest of Arrow tables, record batch readers and pandas
  DataFrames), now one transaction per ingest, with `ingest_parts` to choose between the
  driver's parallel upload and one ordered stream.
- Client-local `spark.read.json()`/`.csv()`/`.parquet()` with Spark-style JSON schema
  inference, the `maxNestedFields` budget and `jsonDocument` mode. Reads keep the files' row
  order by default (`.option("ingestParts", n)` uploads in parallel).
- OpenTelemetry spans for every statement, from the driver (`adbc.telemetry.*` options, or the
  `OTEL_*` environment variables).
- Tests against a live `hardcharger-server` from `ghcr.io/gizmodata/hardcharger:main`: this
  package's own suite (TLS, every sign-in method, ingest, reads, telemetry) and SQLFrame 4.5.0's
  engine suite plus its DuckDB backend tests, vendored by `scripts/vendor_sqlframe_suite.py`.
  Live tests fail, never skip, without a server.
- CI: ruff and mypy gates, unit tests on Python 3.11 to 3.14, live tests on 3.11 and 3.14 and
  with the lowest allowed dependency versions, every README example run against a live server,
  and a release workflow gated on all of it.

### Changed (from sqlframe-gizmosql)

- DuckDB 2.0 refuses single-arrow lambdas (`x -> x + 1`); sessions write `LAMBDA x : x + 1`,
  so `transform`, `filter`, `array_compact` and the other lambda functions work.
- Rows read through Arrow are made what DuckDB's Python client gives: MAP values become dicts
  (struct-like ones become Rows) and INTERVALs become `timedelta`s.
- `table.update(...)`/`.delete(...)`/`.merge(...)` `.execute()` return the affected row
  count, as on DuckDB.
- DataFrames from `ingest()` and client-local CSV/Parquet reads have their columns spelled out
  and registered, so `createOrReplaceTempView()` works on them; a re-ingested table with new
  columns gets its new schema.
- A session whose first query names a qualified table (`information_schema.tables`) no longer
  breaks later client-local reads ("must match the schema's nesting level"), so sqlglot 30.22
  needs no cap.
- An empty JSON input reads as an empty DataFrame instead of failing schema inference.
- `spark.catalog.listCatalogs()`/`listDatabases()`/`listTables()` leave out the server's own
  `_hardcharger_system` catalog.
- `spark.udf.register()` says Python UDFs can't run on a server, instead of an `AttributeError`.

### Removed (from sqlframe-gizmosql)

- `gizmosql.max_msg_size` and the size-limit retries around ingest and JSON reads: Chargewire
  streams uploads over HTTP with no message-size limit.
- The staging table behind `ingest(mode="append")`: an ingest is one transaction.
- The workaround for fetching after DDL/DML, which `adbc-driver-hardcharger` handles.

[Unreleased]: https://github.com/gizmodata/sqlframe-hardcharger/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/gizmodata/sqlframe-hardcharger/releases/tag/v0.1.0
