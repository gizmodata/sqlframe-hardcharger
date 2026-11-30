# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

from __future__ import annotations

import contextlib
import glob
import json
import logging
import os
import re
import shutil
import time
import typing as t
import uuid

import pyarrow as pa
from sqlframe.base.readerwriter import _BaseDataFrameReader, _BaseDataFrameWriter
from sqlframe.base.util import ensure_column_mapping, to_csv
from sqlglot import exp
from sqlglot.helper import ensure_list

from sqlframe_hardcharger.json_schema import (
    DEFAULT_MAP_INFERENCE_THRESHOLD,
    DEFAULT_MAX_NESTED_FIELDS,
    JsonSchemaInferrer,
    datatype_to_from_json_structure,
    spark_type_to_from_json_structure,
    structure_to_sql_literal,
)

if t.TYPE_CHECKING:
    from sqlframe.base._typing import OptionalPrimitiveType, PathOrPaths
    from sqlframe.base.types import StructType

    from sqlframe_hardcharger.dataframe import HardchargerDataFrame
    from sqlframe_hardcharger.session import HardchargerSession  # noqa
    from sqlframe_hardcharger.table import HardchargerTable  # noqa

logger = logging.getLogger(__name__)

# Formats spark.read can parse on the *client* with pyarrow and bulk-ingest to
# the server, instead of asking the server's DuckDB to read the file from its
# own filesystem (which requires the path to exist server-side and is gated
# for non-admin sessions).
_LOCAL_READ_FORMATS = ("json", "csv", "parquet")

# When a directory is passed as the path (Spark-style), which files inside it
# to pick up for each format.
_LOCAL_DIR_PATTERNS = {
    "json": ("*.json", "*.jsonl", "*.ndjson"),
    "csv": ("*.csv",),
    "parquet": ("*.parquet",),
}

# Options the client-side read path actually honors; anything else the user
# set is ignored there (with a warning), since pyarrow's readers don't take
# DuckDB read_* options.
_LOCAL_READ_HANDLED_OPTIONS = {
    "header",
    "sep",
    "delimiter",
    "multiLine",
    "encoding",
    "filename",
    "inferSchema",
    "serverSideRead",
    "jsonDocument",
    "samplingRatio",
    "maxNestedFields",
    "mapInferenceThreshold",
    "columns",
    "ingestParts",
}

#: Client-local reads upload as one ordered stream unless .option("ingestParts", n)
#: says otherwise, so a DataFrame read from a file keeps the file's row order,
#: as Spark's does.
_DEFAULT_READ_INGEST_PARTS = 1


def _truthy(value: t.Any) -> bool:
    return str(value).lower() in ("true", "1")


def _read_ingest_parts(options: t.Dict[str, t.Any]) -> int:
    value = options.get("ingestParts")
    return _DEFAULT_READ_INGEST_PARTS if value in (None, "") else int(value)


def _resolve_local_files(paths: t.List[t.Any], format: str) -> t.Optional[t.List[str]]:
    """Resolve `paths` to concrete files on the client filesystem.

    Returns None (meaning: not a client-local read) unless every path element
    resolves to at least one local file. Remote schemes (s3://, http://, ...)
    are never local.
    """
    resolved: t.List[str] = []
    for path in paths:
        path = str(path)
        if "://" in path:
            return None
        if os.path.isdir(path):
            matches: t.List[str] = []
            for pattern in _LOCAL_DIR_PATTERNS.get(format, ()):
                matches.extend(glob.glob(os.path.join(path, pattern)))
        else:
            matches = [m for m in glob.glob(path) if os.path.isfile(m)]
        if not matches:
            return None
        resolved.extend(sorted(matches))
    return resolved


def _iter_json_documents(
    files: t.List[str], options: t.Dict[str, t.Any], split_arrays: bool
) -> t.Iterator[t.Tuple[str, str]]:
    """Yield ``(document_text, filename)`` pairs: one per non-blank JSONL line,
    or per file with ``multiLine``. With ``split_arrays`` a multiLine file
    holding a top-level JSON array yields one document per element, the way
    Spark's multiLine reader does."""
    encoding = options.get("encoding") or "utf-8"
    multi_line = _truthy(options.get("multiLine", False))
    for file in files:
        with open(file, encoding=encoding) as fh:
            if multi_line:
                text = fh.read()
                if split_arrays:
                    parsed = json.loads(text)
                    if isinstance(parsed, list):
                        for element in parsed:
                            yield json.dumps(element), file
                        continue
                yield text, file
            else:
                for line in fh:
                    line = line.strip()
                    if line:
                        yield line, file


# Target size of one raw-document record batch, in characters. The documents
# stream to the server while the files are read, one batch held at a time, so
# this bounds client memory, whatever the input size.
_JSON_DOCUMENT_BATCH_CHARS = 2 * 1024 * 1024


def _json_documents_schema(add_filename: bool) -> pa.Schema:
    fields = [pa.field("json", pa.large_string())]
    if add_filename:
        fields.append(pa.field("filename", pa.string()))
    return pa.schema(fields)


def _iter_json_document_batches(
    files: t.List[str],
    options: t.Dict[str, t.Any],
    inferrer: t.Optional[JsonSchemaInferrer] = None,
    target_batch_chars: int = _JSON_DOCUMENT_BATCH_CHARS,
    stats: t.Optional[t.Dict[str, int]] = None,
) -> t.Iterator[pa.RecordBatch]:
    """Read JSON files as raw document strings — one row per JSONL line (or per
    file with multiLine) — with NO client-side columnar parsing, yielding
    record batches of about ``target_batch_chars`` characters.

    Only one batch is held at a time, so memory stays bounded however many
    files (or GB) are read. With an ``inferrer``, each document is also folded
    into a streaming Spark-style schema inference on the way through (a single
    ``json.loads`` per record), and the multiLine form splits top-level arrays
    into records like Spark does; without one (``jsonDocument`` mode) the
    documents are not even parsed client-side. ``stats`` (if given) is updated
    with ``rows``, ``chars``, ``batches`` and ``max_batch_rows``.
    """
    schema = _json_documents_schema(add_filename=_truthy(options.get("filename", False)))
    if stats is None:
        stats = {}
    stats.update(rows=0, chars=0, batches=0, max_batch_rows=0)
    documents: t.List[str] = []
    filenames: t.List[str] = []
    pending_chars = 0

    def make_batch() -> pa.RecordBatch:
        columns = [pa.array(documents, type=pa.large_string())]
        if len(schema) > 1:
            columns.append(pa.array(filenames, type=pa.string()))
        stats["batches"] += 1
        stats["max_batch_rows"] = max(stats["max_batch_rows"], len(documents))
        return pa.RecordBatch.from_arrays(columns, schema=schema)

    for document, file in _iter_json_documents(files=files, options=options, split_arrays=inferrer is not None):
        if inferrer is not None:
            inferrer.observe(document=document)
        documents.append(document)
        filenames.append(file)
        pending_chars += len(document)
        stats["rows"] += 1
        stats["chars"] += len(document)
        if pending_chars >= target_batch_chars:
            yield make_batch()
            documents, filenames, pending_chars = [], [], 0
    if documents:
        yield make_batch()


def _read_json_documents_to_arrow(
    files: t.List[str],
    options: t.Dict[str, t.Any],
    inferrer: t.Optional[JsonSchemaInferrer] = None,
) -> pa.Table:
    """Materialize :func:`_iter_json_document_batches` as one table. Holds
    every document in memory — the read path streams the batches instead."""
    schema = _json_documents_schema(add_filename=_truthy(options.get("filename", False)))
    batches = list(_iter_json_document_batches(files=files, options=options, inferrer=inferrer))
    return pa.Table.from_batches(batches, schema=schema)


def _read_local_to_arrow(
    format: str,
    files: t.List[str],
    options: t.Dict[str, t.Any],
    schema_names: t.Optional[t.List[str]] = None,
) -> pa.Table:
    """Parse client-local files into a single pyarrow Table."""
    ignored = {k for k, v in options.items() if v is not None} - _LOCAL_READ_HANDLED_OPTIONS
    if ignored:
        logger.warning(
            "Reading %s client-side with pyarrow; ignoring unsupported options: %s. "
            "Pass serverSideRead=True to force a server-side read_%s() instead.",
            format,
            sorted(ignored),
            format,
        )
    add_filename = _truthy(options.get("filename", False))
    tables = []
    for file in files:
        # (json takes the raw-document + from_json route in _load_json_typed
        # instead of pyarrow.json; see json_schema.py.)
        if format == "csv":
            import pyarrow.csv as pa_csv

            header = _truthy(options.get("header", False))
            if header:
                read_options = pa_csv.ReadOptions()
            elif schema_names:
                read_options = pa_csv.ReadOptions(column_names=schema_names)
            else:
                read_options = pa_csv.ReadOptions(autogenerate_column_names=True)
            delimiter = options.get("sep") or options.get("delimiter") or ","
            table = pa_csv.read_csv(
                file,
                read_options=read_options,
                parse_options=pa_csv.ParseOptions(delimiter=delimiter),
            )
            if not header and not schema_names:
                # Match Spark's autogenerated column names (_c0, _c1, ...)
                table = table.rename_columns([f"_c{i}" for i in range(table.num_columns)])
        elif format == "parquet":
            import pyarrow.parquet as pa_parquet

            table = pa_parquet.read_table(file)
        else:  # pragma: no cover - guarded by _LOCAL_READ_FORMATS
            raise ValueError(f"Unsupported client-side read format: {format}")
        if add_filename:
            table = table.append_column("filename", pa.array([file] * table.num_rows, type=pa.string()))
        tables.append(table)
    if len(tables) == 1:
        return tables[0]
    return pa.concat_tables(tables, promote_options="permissive")


class HardchargerDataFrameReader(
    _BaseDataFrameReader["HardchargerSession", "HardchargerDataFrame", "HardchargerTable"]
):
    def schema(self, schema: t.Union[StructType, str]) -> HardchargerDataFrameReader:
        """Specifies the input schema, as in Spark: ``spark.read.schema(s).json(path)``.

        Parameters
        ----------
        schema : :class:`pyspark.sql.types.StructType` or str
            a :class:`pyspark.sql.types.StructType` object or a DDL-formatted
            string (For example ``col0 INT, col1 DOUBLE``).

        A ``schema=`` given to ``json()``, ``csv()``, ``load()`` ... takes
        precedence over this one.
        """
        from sqlframe.base.types import StructType as _StructType

        if not isinstance(schema, (_StructType, str)):
            raise TypeError(f"schema should be StructType or string, got {type(schema).__name__}")
        self.state_schema = schema
        return self

    def load(
        self,
        path: t.Optional[PathOrPaths] = None,
        format: t.Optional[str] = None,
        schema: t.Optional[t.Union[StructType, str]] = None,
        **options: OptionalPrimitiveType,
    ) -> HardchargerDataFrame:
        """Loads data from a data source and returns it as a :class:`DataFrame`.

        .. versionadded:: 1.4.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        path : str or list, t.Optional
            t.Optional string or a list of string for file-system backed data sources.
        format : str, t.Optional
            t.Optional string for format of the data source. Default to 'parquet'.
        schema : :class:`pyspark.sql.types.StructType` or str, t.Optional
            t.Optional :class:`pyspark.sql.types.StructType` for the input schema
            or a DDL-formatted string (For example ``col0 INT, col1 DOUBLE``).
        **options : dict
            all other string options

        Examples
        --------
        Load a CSV file with format, schema and options specified.

        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     # Write a DataFrame into a CSV file with a header
        ...     df = spark.createDataFrame([{"age": 100, "name": "Hyukjin Kwon"}])
        ...     df.write.option("header", True).mode("overwrite").format("csv").save(d)
        ...
        ...     # Read the CSV file as a DataFrame with 'nullValue' option set to 'Hyukjin Kwon',
        ...     # and 'header' option set to `True`.
        ...     df = spark.read.load(
        ...         d, schema=df.schema, format="csv", nullValue="Hyukjin Kwon", header=True)
        ...     df.printSchema()
        ...     df.show()
        root
         |-- age: long (nullable = true)
         |-- name: string (nullable = true)
        +---+----+
        |age|name|
        +---+----+
        |100|NULL|
        +---+----+
        """
        # Merge state_options with provided options, with provided options taking precedence
        merged_options = {**self.state_options, **options}
        if schema is None:
            schema = getattr(self, "state_schema", None)

        format = format or self.state_format_to_read
        # serverSideRead is our own option, not a DuckDB read_* named
        # parameter — pop it so it never reaches the generated SQL.
        server_side_read = _truthy(merged_options.pop("serverSideRead", False))
        # jsonDocument mode: ship the raw JSON documents as strings into a
        # single JSON column, with no client-side parsing or schema inference
        # at all. This is the only viable route for document-shaped data whose
        # nested schema is unstable across rows — typed inference (client- or
        # server-side) unions every field ever seen and explodes memory.
        if _truthy(merged_options.get("jsonDocument", False)):
            if format != "json":
                raise ValueError("The 'jsonDocument' option only applies to format='json'")
            if schema:
                raise ValueError(
                    "'jsonDocument' reads produce a single raw JSON column, so a schema "
                    "cannot be applied client-side — type the fields you need server-side "
                    "instead, e.g. SELECT from_json(json, '{...structure...}') or "
                    "(json->>'$.path')::TYPE."
                )
            if server_side_read:
                raise ValueError("'jsonDocument' is a client-side read; it cannot be combined with 'serverSideRead'")
            local_files = _resolve_local_files(paths=ensure_list(path), format="json")
            if local_files is None:
                raise FileNotFoundError(
                    f"'jsonDocument' requires the path(s) to exist on the client filesystem; nothing matched {path!r}"
                )
            return self._load_json_documents(files=local_files, options=merged_options, path=path)
        # JSON fast path: stream the raw documents to the server and infer the
        # schema Spark-style on the client as they go by (or apply the user's
        # schema), then expand them into typed columns server-side with
        # DuckDB's from_json(). See json_schema.py for why this — rather than
        # pyarrow's read_json — is what keeps unstable, document-shaped JSON
        # loadable while still giving one typed column per top-level key.
        if path is not None and format == "json" and not server_side_read:
            local_files = _resolve_local_files(paths=ensure_list(path), format="json")
            if local_files is not None:
                return self._load_json_typed(files=local_files, schema=schema, options=merged_options, path=path)
        # Fast path: if the file(s) exist on the *client* filesystem, parse
        # them locally with pyarrow and bulk-ingest via ADBC adbc_ingest()
        # into a session-scoped temporary table, instead of asking the
        # server's DuckDB to read a path off its own filesystem (which only
        # works when the server can see the file, and is gated for non-admin
        # sessions). Opt out with .option("serverSideRead", True).
        if path is not None and format in _LOCAL_READ_FORMATS and not server_side_read:
            local_files = _resolve_local_files(paths=ensure_list(path), format=format)
            if local_files is not None:
                return self._load_via_client_ingest(
                    files=local_files, format=format, schema=schema, options=merged_options, path=path
                )
        if schema:
            column_mapping = ensure_column_mapping(schema)
            select_column_mapping = column_mapping.copy()
            if merged_options.get("filename"):
                select_column_mapping["filename"] = "VARCHAR"
            select_columns = [x.expression for x in self._to_casted_columns(select_column_mapping)]
            if format == "csv":
                merged_options["columns"] = column_mapping  # type: ignore
        else:
            select_columns = [exp.Star()]
        if format == "delta":
            from_clause = f"delta_scan('{path}')"
        elif format:
            merged_options.pop("inferSchema", None)
            paths = ",".join([f"'{path}'" for path in ensure_list(path)])
            from_clause = f"read_{format}([{paths}], {to_csv(merged_options)})"
        else:
            from_clause = f"'{path}'"
        df = self.session.sql(exp.select(*select_columns).from_(from_clause), qualify=False)
        if select_columns == [exp.Star()]:
            # Thread serverSideRead through the schema-inference recursion so
            # the second pass takes the same (server-side) route.
            return self.load(
                path=path, format=format, schema=df.schema, serverSideRead=server_side_read, **merged_options
            )
        self.session._last_loaded_file = path  # type: ignore
        return df

    def _load_via_client_ingest(
        self,
        files: t.List[str],
        format: str,
        schema: t.Optional[t.Union[StructType, str]],
        options: t.Dict[str, t.Any],
        path: t.Optional[PathOrPaths],
    ) -> HardchargerDataFrame:
        """Parse client-local files with pyarrow and bulk-ingest them into a
        session-scoped temporary table, returning a DataFrame over it."""
        schema_names: t.Optional[t.List[str]] = None
        select_columns: t.Optional[t.List[exp.Expr]] = None
        if schema:
            column_mapping = ensure_column_mapping(schema)
            select_column_mapping = column_mapping.copy()
            if _truthy(options.get("filename", False)):
                select_column_mapping["filename"] = "VARCHAR"
            select_columns = [x.expression for x in self._to_casted_columns(select_column_mapping)]
            schema_names = list(column_mapping)
        parse_started = time.perf_counter()
        arrow_table = _read_local_to_arrow(format=format, files=files, options=options, schema_names=schema_names)
        parse_seconds = time.perf_counter() - parse_started
        table_name = f"sqlframe_hardcharger_read_{uuid.uuid4().hex[:12]}"
        logger.info(
            "Parsed %d %s file(s) client-side in %.2fs (%d rows, %.1f MB in memory); "
            "bulk-ingesting into temporary table %s",
            len(files),
            format,
            parse_seconds,
            arrow_table.num_rows,
            arrow_table.nbytes / (1024 * 1024),
            table_name,
        )
        self.session.ingest(
            table_name=table_name,
            data=arrow_table,
            mode="create",
            temporary=True,
            ingest_parts=_read_ingest_parts(options=options),
        )
        if select_columns:
            df = self.session.sql(exp.select(*select_columns).from_(table_name), qualify=False)
        else:
            df = self.session._dataframe_over_table(table_name=table_name)
        self.session._last_loaded_file = path  # type: ignore
        return df

    def _ingest_json_documents(
        self,
        table_name: str,
        files: t.List[str],
        options: t.Dict[str, t.Any],
        inferrer: t.Optional[JsonSchemaInferrer],
    ) -> t.Dict[str, int]:
        """Stream raw JSON documents into a new temporary table as one ingest,
        reading the files while they upload, so client memory stays bounded by
        a batch instead of growing with the input. ``inferrer`` (if given)
        observes every document on the way through.

        Returns the read stats. The ingest is one transaction, so a failure
        (a malformed document, a lost connection) leaves no rows behind; the
        table itself is dropped too.
        """
        schema = _json_documents_schema(add_filename=_truthy(options.get("filename", False)))
        stats: t.Dict[str, int] = {}
        read_errors: t.List[Exception] = []

        def batches() -> t.Iterator[pa.RecordBatch]:
            # The driver consumes the reader through the Arrow C stream
            # interface, which reduces a Python exception to its message;
            # keep the original so callers still see e.g. a JSONDecodeError.
            try:
                yield from _iter_json_document_batches(
                    files=files,
                    options=options,
                    inferrer=inferrer,
                    target_batch_chars=_JSON_DOCUMENT_BATCH_CHARS,
                    stats=stats,
                )
            except Exception as exc:
                read_errors.append(exc)
                raise

        reader = pa.RecordBatchReader.from_batches(schema=schema, batches=batches())
        try:
            self.session.ingest(
                table_name=table_name,
                data=reader,
                mode="create",
                temporary=True,
                ingest_parts=_read_ingest_parts(options=options),
            )
        except Exception as exc:
            with contextlib.suppress(Exception):
                self.session._cur.execute(f"DROP TABLE IF EXISTS {table_name}")
            if read_errors:
                raise read_errors[0] from exc
            raise
        return stats

    def _load_json_typed(
        self,
        files: t.List[str],
        schema: t.Optional[t.Union[StructType, str]],
        options: t.Dict[str, t.Any],
        path: t.Optional[PathOrPaths],
    ) -> HardchargerDataFrame:
        """Spark-compatible JSON read: raw documents are bulk-ingested into a
        temporary staging table, then expanded into a typed temporary table
        with ``from_json(json, structure)`` — one column per top-level key,
        nested objects/arrays as STRUCT/LIST columns, and (unlike Spark)
        oversized nested subtrees collapsed to JSON columns."""
        ignored = {k for k, v in options.items() if v is not None} - _LOCAL_READ_HANDLED_OPTIONS
        if ignored:
            logger.warning(
                "Reading json client-side; ignoring unsupported options: %s. "
                "Pass serverSideRead=True to force a server-side read_json() instead.",
                sorted(ignored),
            )
        add_filename = _truthy(options.get("filename", False))
        structure: t.Dict[str, t.Any] = {}
        if schema is not None:
            # A DDL string ("id INT, meta STRUCT<score: DOUBLE>") is parsed as
            # one Spark STRUCT type so nested types (which contain commas and
            # spaces themselves) survive. A StructType is walked as it is:
            # flattening it to a type string and parsing that again would lose
            # every nested field name that isn't a plain identifier ($oid, a-b).
            if isinstance(schema, str):
                ddl_struct = exp.DataType.build(f"STRUCT<{schema}>", dialect=self.session.input_dialect)
                structure = {
                    column_def.this.name: datatype_to_from_json_structure(data_type=column_def.args["kind"])
                    for column_def in ddl_struct.expressions
                }
            else:
                structure = spark_type_to_from_json_structure(data_type=schema)
        max_nested_fields_option = options.get("maxNestedFields", DEFAULT_MAX_NESTED_FIELDS)
        sampling_ratio = float(options.get("samplingRatio") or 1.0)
        max_nested_fields = None if max_nested_fields_option in (None, "", "none") else int(max_nested_fields_option)
        map_threshold_option = options.get("mapInferenceThreshold", DEFAULT_MAP_INFERENCE_THRESHOLD)
        map_inference_threshold = (
            None if map_threshold_option in (None, "", "none", -1, "-1") else int(map_threshold_option)
        )

        inferrer = (
            None
            if schema is not None
            else JsonSchemaInferrer(
                sampling_ratio=sampling_ratio,
                max_nested_fields=max_nested_fields,
                map_inference_threshold=map_inference_threshold,
            )
        )

        # The raw documents stream into the staging table while they are read
        # (and inferred); only the inferred structure, not the data, is kept.
        staging_table = f"sqlframe_hardcharger_read_{uuid.uuid4().hex[:12]}_raw"
        table_name = f"sqlframe_hardcharger_read_{uuid.uuid4().hex[:12]}"
        read_started = time.perf_counter()
        stats = self._ingest_json_documents(table_name=staging_table, files=files, options=options, inferrer=inferrer)
        read_seconds = time.perf_counter() - read_started
        if inferrer is not None and stats["rows"] == 0:
            # Empty input (empty files, or only blank lines): an empty DataFrame with no
            # columns, as Spark gives for it, rather than an inference error.
            self.session._cur.execute(f"DROP TABLE IF EXISTS {staging_table}")
            self.session._last_loaded_file = path  # type: ignore
            return self.session.createDataFrame(data=[])
        try:
            if inferrer is not None:
                structure = inferrer.structure()
                if not structure:
                    # Every top-level field was only ever {}: Spark drops them all and gives a
                    # DataFrame with no columns, as it does for empty input.
                    self.session._cur.execute(f"DROP TABLE IF EXISTS {staging_table}")
                    self.session._last_loaded_file = path  # type: ignore
                    return self.session.createDataFrame(data=[])
                map_fields = inferrer.map_fields()
                if map_fields:
                    logger.info(
                        "JSON schema inference typed %d object(s) whose keys vary from document to document as "
                        "MAP(VARCHAR, ...) (mapInferenceThreshold=%s): %s",
                        len(map_fields),
                        inferrer.map_inference_threshold,
                        ", ".join(map_fields[:20]) + (" ..." if len(map_fields) > 20 else ""),
                    )
                case_collisions = inferrer.case_collision_fields()
                if case_collisions:
                    logger.warning(
                        "JSON objects whose keys differ only in case are kept as JSON text (a DuckDB struct "
                        "can't hold both; query them with get_json_object()): %s",
                        ", ".join(case_collisions[:20]) + (" ..." if len(case_collisions) > 20 else ""),
                    )
                collapsed = inferrer.collapsed_fields()
                if collapsed:
                    logger.warning(
                        "JSON schema inference collapsed %d nested field(s) wider than maxNestedFields=%s "
                        "to JSON columns (query them with get_json_object()/from_json()): %s",
                        len(collapsed),
                        inferrer.max_nested_fields,
                        ", ".join(collapsed[:20]) + (" ..." if len(collapsed) > 20 else ""),
                    )
            # DuckDB column names are case-insensitive; Spark's are not.
            seen: t.Dict[str, str] = {}
            for name in structure:
                if name.lower() in seen:
                    raise ValueError(
                        f"JSON keys {seen[name.lower()]!r} and {name!r} differ only in case, which Hardcharger "
                        "column names cannot; read with .option('jsonDocument', True) and extract them "
                        "explicitly instead."
                    )
                seen[name.lower()] = name
            if add_filename and "filename" in seen:
                raise ValueError("The JSON already has a top-level 'filename' key; cannot add the filename column")
            logger.info(
                "Streamed %d JSON document(s) from %d file(s) in %.2fs (%.1f M characters, %d batch(es); "
                "%d top-level column(s) %s); expanding into temporary table %s",
                stats["rows"],
                len(files),
                read_seconds,
                stats["chars"] / 1e6,
                stats["batches"],
                len(structure),
                "inferred" if inferrer is not None else "from the supplied schema",
                table_name,
            )
            extra_columns = ', "filename"' if add_filename else ""
            self.session._cur.execute(
                f"CREATE TEMPORARY TABLE {table_name} AS "
                f"SELECT __doc.*{extra_columns} FROM ("
                f'SELECT from_json("json", {structure_to_sql_literal(structure)}) AS __doc{extra_columns} '
                f"FROM {staging_table})"
            )
        finally:
            self.session._cur.execute(f"DROP TABLE IF EXISTS {staging_table}")
        # Register the typed table's schema with sqlframe's catalog (see
        # _load_json_documents for why). The catalog's own listColumns() can't
        # see TEMPORARY tables, so introspect with DESCRIBE and hand the types
        # over in the session's input (Spark) dialect, which is what
        # add_table() registers them under.
        df = self.session._dataframe_over_table(table_name=table_name)
        self.session._last_loaded_file = path  # type: ignore
        return df

    def _load_json_documents(
        self,
        files: t.List[str],
        options: t.Dict[str, t.Any],
        path: t.Optional[PathOrPaths],
    ) -> HardchargerDataFrame:
        """Ship raw JSON documents into a temporary table's single JSON column."""
        table_name = f"sqlframe_hardcharger_read_{uuid.uuid4().hex[:12]}"
        read_started = time.perf_counter()
        stats = self._ingest_json_documents(table_name=table_name, files=files, options=options, inferrer=None)
        logger.info(
            "Streamed %d raw JSON document(s) from %d file(s) into temporary table %s in %.2fs "
            "(%.1f M characters, %d batch(es), no client-side parsing)",
            stats["rows"],
            len(files),
            table_name,
            time.perf_counter() - read_started,
            stats["chars"] / 1e6,
            stats["batches"],
        )
        # Upgrade the column from VARCHAR to DuckDB's JSON type so ->/->>/
        # json_* operators work without explicit casts. Validates the documents
        # as a side effect. Best-effort: DuckDB implicitly casts VARCHAR to
        # JSON anyway, so a failure here only costs ergonomics.
        try:
            self.session._cur.execute(f'ALTER TABLE {table_name} ALTER COLUMN "json" SET DATA TYPE JSON')
        except Exception as exc:
            logger.warning("Could not convert %s.json to the JSON type (left as VARCHAR): %s", table_name, exc)
        # Register the table's (known, tiny) schema with sqlframe's catalog:
        # once ANY table schema is known to the session (e.g. a temp view was
        # created), sqlglot's qualify switches to strict column validation and
        # would reject references to this table's columns otherwise.
        column_names = _json_documents_schema(add_filename=_truthy(options.get("filename", False))).names
        column_mapping = {name: "TEXT" if name == "filename" else "JSON" for name in column_names}
        self.session._add_table_matching_depth(table_name=table_name, column_mapping=column_mapping)
        # Name the columns explicitly (they're known: json [+ filename]) so the
        # DataFrame has a concrete schema without any catalog introspection —
        # a lazy SELECT * breaks e.g. createOrReplaceTempView(). Backtick
        # quoting: session.sql() parses with the Spark input dialect, where
        # double quotes would mean string literals.
        select_list = ", ".join(f"`{name}`" for name in column_names)
        df = self.session.sql(f"SELECT {select_list} FROM {table_name}")
        self.session._last_loaded_file = path  # type: ignore
        return df


# --- Writing ------------------------------------------------------------------------------------

# A client-side overwrite replaces a folder only if every entry in it is a regular file a Parquet
# write makes (this writer's or Spark's), or one of the harmless files operating systems and Spark
# leave next to them. Anything else (another file, a sub-folder, a link) and it refuses, so a
# mistyped path can't delete someone's files.
_CLIENT_WRITE_OWN_FILES = re.compile(r"^(part-.*\.parquet|\..*\.crc|_SUCCESS|_committed_.*|_started_.*)$")
_CLIENT_WRITE_HARMLESS_FILES = {".DS_Store", "desktop.ini", "Thumbs.db", "_metadata", "_common_metadata"}

# A URL: a scheme of two or more letters (so a Windows drive letter isn't one) and a slash
# ("s3://...", "dbfs:/..."); "run:1/out" is a relative path.
_URL_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]+:/")
# Folders this writer leaves inside a target when a process dies mid-append. One younger than
# this may belong to an append still running elsewhere, so it isn't taken as a leftover.
_CLIENT_WRITE_OWN_FOLDERS = re.compile(r"^\.sqlframe-hardcharger-staging-[0-9a-f]+$")
_CLIENT_WRITE_STALE_SECONDS = 3600

# How much of a result a client-side write fetches at a time, estimated from each row's size as
# text. The server sizes result batches by rows only (result_batch_rows, 122,880 by default),
# which for wide rows is gigabytes per batch, so the writer fetches rowid ranges whose estimated
# size the server adds up, rather than the result as one stream.
_CLIENT_WRITE_PAGE_BYTES = 128 * 1024 * 1024

# Spark's parquet compression names: what pyarrow calls them (None: uncompressed), and the
# extension Spark puts in the file name.
_PARQUET_CODECS: t.Dict[str, t.Tuple[t.Optional[str], str]] = {
    "none": (None, ""),
    "uncompressed": (None, ""),
    "snappy": ("snappy", ".snappy"),
    "gzip": ("gzip", ".gz"),
    "zstd": ("zstd", ".zstd"),
    "lz4": ("lz4", ".lz4raw"),
    "brotli": ("brotli", ".br"),
}

_WRITE_MODES = {"error", "errorifexists", "default", "ignore", "overwrite", "append"}

# Columns of the temporary table a client-side write pages through: a user column named rowid
# (which would hide DuckDB's rowid) is renamed to this while paging.
_PAGING_ROWID_COLUMN = "__sqlframe_hardcharger_rowid"


def _quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _copy_options_sql(options: t.Dict[str, t.Any]) -> str:
    """``COPY ... TO`` options as SQL: names must be plain identifiers, values become literals
    unless they are plain words or numbers (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1)."""
    parts = []
    for name, value in options.items():
        if value is None or value == []:
            continue
        if name == "partitionBy":
            # Spark's partitionBy("a", "b") is DuckDB's PARTITION_BY (a, b).
            columns = [value] if isinstance(value, str) else list(value)
            parts.append(f"PARTITION_BY ({', '.join(_quote_identifier(str(column)) for column in columns)})")
            continue
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(name)):
            raise ValueError(f"Invalid write option name: {name!r}")
        if isinstance(value, bool):
            rendered = "true" if value else "false"
        elif isinstance(value, (int, float)):
            rendered = str(value)
        elif re.fullmatch(r"[A-Za-z0-9_.]+", str(value)):
            rendered = str(value)
        else:
            rendered = _quote_literal(str(value))
        parts.append(f"{name} {rendered}")
    return ", ".join(parts)


class _ClientWritePlan(t.NamedTuple):
    path: str  # as the user gave it, for messages
    target: str  # absolute, ~ expanded
    mode: str
    codec: t.Optional[str]
    extension: str  # e.g. ".snappy.parquet"
    max_records: int
    exists: bool
    skip: bool  # mode ignore and the target exists


def _normalize_mode(mode: t.Optional[str]) -> str:
    normalized = (mode or "error").lower()
    if normalized == "none":
        normalized = "error"
    if normalized not in _WRITE_MODES:
        raise ValueError(f"Unsupported mode: {mode!r} (one of {sorted(_WRITE_MODES)})")
    return "error" if normalized in ("errorifexists", "default") else normalized


def _foreign_entries(folder: str) -> t.List[str]:
    """Entries of ``folder`` an overwrite must not delete: anything that isn't a regular file
    named as a Parquet write (or the OS) names its files."""
    foreign = []
    for entry in os.scandir(folder):
        own = (
            entry.is_file(follow_symlinks=False)
            and (_CLIENT_WRITE_OWN_FILES.match(entry.name) or entry.name in _CLIENT_WRITE_HARMLESS_FILES)
        ) or (
            entry.is_dir(follow_symlinks=False)
            and bool(_CLIENT_WRITE_OWN_FOLDERS.match(entry.name))
            and time.time() - entry.stat(follow_symlinks=False).st_mtime > _CLIENT_WRITE_STALE_SECONDS
        )
        if not own:
            foreign.append(entry.name + ("/" if entry.is_dir(follow_symlinks=False) else ""))
    return sorted(foreign)


def _plan_client_side_write(
    path: t.Any, mode: t.Optional[str], file_format: t.Optional[str], options: t.Dict[str, t.Any]
) -> _ClientWritePlan:
    """Check everything a client-side write needs before anything runs: the arguments, and what is
    at the target now. Raises on anything it can't do; nothing is written or changed here."""
    file_format = (file_format or "parquet").lower()
    if file_format != "parquet":
        raise ValueError(f"clientSideWrite writes parquet only, not {file_format!r}")
    if options.pop("partitionBy", None):
        raise NotImplementedError("clientSideWrite does not support partitionBy")
    compression_name = str(options.pop("compression", None) or "snappy").lower()
    if compression_name not in _PARQUET_CODECS:
        raise ValueError(f"Unsupported parquet compression {compression_name!r}: one of {sorted(_PARQUET_CODECS)}")
    codec, codec_extension = _PARQUET_CODECS[compression_name]
    max_records_option = options.pop("maxRecordsPerFile", None)
    try:
        max_records = int(max_records_option or 0)
    except (TypeError, ValueError):
        raise ValueError(f"maxRecordsPerFile must be a whole number, got {max_records_option!r}") from None
    if max_records < 0:
        raise ValueError(f"maxRecordsPerFile must be 0 (no limit) or more, got {max_records}")
    ignored = {k for k, v in options.items() if v is not None}
    if ignored:
        logger.warning("Writing parquet client-side; ignoring unsupported options: %s", sorted(ignored))
    write_mode = _normalize_mode(mode=mode)

    path = "" if path is None else str(path)
    local = path
    if path[:5].lower() == "file:":
        # file:/abs, file:///abs and file://localhost/abs (percent-encoded) are local paths.
        import urllib.parse

        parsed = urllib.parse.urlparse(path)
        if parsed.netloc not in ("", "localhost"):
            raise ValueError(f"clientSideWrite writes to this machine; {path!r} names host {parsed.netloc!r}")
        local = urllib.parse.unquote(parsed.path)
    elif _URL_SCHEME.match(path):
        raise ValueError(
            f"clientSideWrite writes to the client's file system; {path!r} is a URL "
            "(leave clientSideWrite off to have the server write it)"
        )
    if not local.strip():
        raise ValueError("clientSideWrite needs a path")
    target = os.path.abspath(os.path.expanduser(local))
    exists = os.path.lexists(target)
    if exists:
        if os.path.islink(target):
            if write_mode == "ignore":
                return _ClientWritePlan(path, target, write_mode, codec, "", max_records, exists, True)
            if write_mode == "append" and os.path.isdir(target):
                target = os.path.realpath(target)  # append writes into the folder the link names
            elif write_mode == "error":
                raise FileExistsError(f"Path already exists: {path}")
            else:
                raise FileExistsError(
                    f"{path} is a symbolic link; give the folder it points to ({os.path.realpath(target)})"
                )
        if not os.path.isdir(target):
            if write_mode == "ignore":
                return _ClientWritePlan(path, target, write_mode, codec, "", max_records, exists, True)
            raise FileExistsError(f"{path} is a file, not a folder of part files; it is left as it is")
        if write_mode == "error":
            raise FileExistsError(f"Path already exists: {path}")
        if write_mode == "overwrite":
            foreign = _foreign_entries(folder=target)
            if foreign:
                raise FileExistsError(
                    f"Refusing to overwrite {path}: it holds things a parquet write didn't make "
                    f"({', '.join(foreign[:5])}{' ...' if len(foreign) > 5 else ''})"
                )
    return _ClientWritePlan(
        path=path,
        target=target,
        mode=write_mode,
        codec=codec,
        extension=f"{codec_extension}.parquet",
        max_records=max_records,
        exists=exists,
        skip=exists and write_mode == "ignore",
    )


class _StagedWrite(t.NamedTuple):
    plan: _ClientWritePlan
    staging: str
    created_parents: t.List[str]
    rows: int


def _stage_client_side_write(cur: t.Any, table: str, plan: _ClientWritePlan) -> _StagedWrite:
    """Fetch ``table`` (a temporary table this writer created) and write it, as Spark lays files
    out, into a staging folder: ``part-00000-<id>-c000<ext>`` files (the ``cNNN`` counter rolls
    with ``maxRecordsPerFile``) and an empty ``_SUCCESS``. Nothing at the target changes; on any
    failure the staging folder (and any parent folder made for it) is removed.

    Rows are fetched in rowid ranges whose estimated size (each row's length as text, added up
    by the server) is about ``_CLIENT_WRITE_PAGE_BYTES``; a single row larger than that is
    fetched on its own."""
    import pyarrow.parquet as pa_parquet

    target = plan.target
    parent = os.path.dirname(target)
    created_parents: t.List[str] = []
    probe = parent
    while probe and not os.path.exists(probe):
        created_parents.append(probe)
        probe = os.path.dirname(probe)
    os.makedirs(parent, exist_ok=True)
    token = uuid.uuid4().hex[:12]
    if plan.mode == "append" and plan.exists:
        # Inside the folder, so the final moves never cross file systems (the folder may be a mount).
        staging = os.path.join(target, f".sqlframe-hardcharger-staging-{token}")
    else:
        staging = os.path.join(parent, f".{os.path.basename(target)}.sqlframe-hardcharger-{token}")
    os.makedirs(staging)
    write_id = uuid.uuid4()
    rows = files = 0
    try:
        # A user column named rowid would hide DuckDB's rowid: rename it while paging, and back.
        cur.execute(f"DESCRIBE {table}")
        columns = [row[0] for row in cur.fetchall()]
        renamed = [name for name in columns if name.lower() == "rowid"]
        select_list = "*"
        if renamed:
            cur.execute(f"ALTER TABLE {table} RENAME COLUMN {_quote_identifier(renamed[0])} TO {_PAGING_ROWID_COLUMN}")
            cur.fetchall()
            select_list = f"* RENAME ({_PAGING_ROWID_COLUMN} AS {_quote_identifier(renamed[0])})"
        try:
            cur.execute(f"SELECT count(*) FROM {table}")
            total_rows = cur.fetchall()[0][0]
            row_alias = "__sqlframe_hardcharger_row"
            cur.execute(
                f"SELECT min(rowid) AS start FROM ("
                f"SELECT rowid, sum(strlen(CAST({row_alias} AS VARCHAR))) "
                f"OVER (ORDER BY rowid ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS before "
                f"FROM {table} AS {row_alias}) "
                f"GROUP BY floor(coalesce(before, 0) / {_CLIENT_WRITE_PAGE_BYTES}) ORDER BY start"
            )
            starts = [row[0] for row in cur.fetchall()] or [0]
            bounds = list(zip(starts, starts[1:] + [total_rows]))

            writer: t.Any = None
            in_file = 0
            schema: t.Any = None

            def open_file(counter: int) -> t.Any:
                name = f"part-00000-{write_id}-c{counter:03d}{plan.extension}"
                return pa_parquet.ParquetWriter(
                    where=os.path.join(staging, name), schema=schema, compression=plan.codec or "none"
                )

            try:
                for start, stop in bounds:
                    cur.execute(
                        f"SELECT {select_list} FROM {table} AS __sqlframe_hardcharger_page "
                        # Qualified: a renamed user column "rowid" in the output would win an unqualified one.
                        f"WHERE __sqlframe_hardcharger_page.rowid >= {start} "
                        f"AND __sqlframe_hardcharger_page.rowid < {stop} "
                        "ORDER BY __sqlframe_hardcharger_page.rowid"
                    )
                    page = cur.fetch_arrow_table()
                    if schema is None:
                        schema = page.schema
                    for batch in page.to_batches():
                        offset = 0
                        while offset < batch.num_rows:
                            if writer is None:
                                writer = open_file(counter=files)
                                files += 1
                                in_file = 0
                            take = batch.num_rows - offset
                            if plan.max_records:
                                take = min(take, plan.max_records - in_file)
                            writer.write_batch(batch.slice(offset=offset, length=take))
                            offset += take
                            in_file += take
                            rows += take
                            if plan.max_records and in_file >= plan.max_records:
                                writer.close()
                                writer = None
                    del page
                    # Keep the staging folder's time current: an overwrite treats one untouched
                    # for an hour as a dead process's leftover.
                    os.utime(staging)
                if files == 0:
                    if schema is None:
                        cur.execute(f"SELECT {select_list} FROM {table} LIMIT 0")
                        schema = cur.fetch_arrow_table().schema
                    # No rows: Spark still writes one file holding the schema.
                    writer = open_file(counter=0)
                    files = 1
            finally:
                if writer is not None:
                    writer.close()
        finally:
            if renamed:
                with contextlib.suppress(Exception):
                    cur.execute(
                        f"ALTER TABLE {table} RENAME COLUMN {_PAGING_ROWID_COLUMN} TO {_quote_identifier(renamed[0])}"
                    )
                    cur.fetchall()
        if rows != total_rows:
            raise RuntimeError(
                f"Client-side write read {rows} row(s) of {total_rows}; nothing was written to {plan.path}"
            )
        open(os.path.join(staging, "_SUCCESS"), "w").close()
    except BaseException:
        _abort_client_side_write(staged=_StagedWrite(plan, staging, created_parents, rows))
        raise
    return _StagedWrite(plan=plan, staging=staging, created_parents=created_parents, rows=rows)


def _abort_client_side_write(staged: _StagedWrite) -> None:
    """Remove a staged write that won't be committed, and parent folders made for it."""
    shutil.rmtree(staged.staging, ignore_errors=True)
    for folder in staged.created_parents:
        with contextlib.suppress(OSError):
            os.rmdir(folder)


def _commit_client_side_write(staged: _StagedWrite) -> None:
    """Move a staged write into place. An append moves all of its files into the folder or none.
    A new or overwritten target is swapped in: an existing folder is checked again (the fetch may
    have taken hours), set aside, and put back if the swap fails, Ctrl-C included. If something
    else appeared at the target meanwhile (another writer), it is left alone, and the error says
    where the set-aside folder is. Any failure removes the staging folder."""
    plan, staging, target = staged.plan, staged.staging, staged.plan.target
    if plan.mode == "append" and plan.exists:
        moved: t.List[str] = []
        try:
            for name in sorted(os.listdir(staging), key=lambda n: n == "_SUCCESS"):
                destination = os.path.join(target, name)
                if name != "_SUCCESS" and os.path.lexists(destination):
                    raise FileExistsError(f"{destination} appeared during the write")
                os.replace(os.path.join(staging, name), destination)
                moved.append(name)
            os.rmdir(staging)
        except BaseException:
            for name in moved:  # all or none: take back what was moved in
                if name != "_SUCCESS":
                    with contextlib.suppress(OSError):
                        os.remove(os.path.join(target, name))
            _abort_client_side_write(staged=staged)
            raise
        return

    parent = os.path.dirname(target)
    backup = os.path.join(parent, f".{os.path.basename(target)}.sqlframe-hardcharger-old-{uuid.uuid4().hex[:12]}")
    backed_up = False
    try:
        if plan.mode == "overwrite" and os.path.lexists(target):
            if os.path.islink(target) or not os.path.isdir(target):
                raise FileExistsError(f"{plan.path} changed during the write; nothing was replaced")
            foreign = _foreign_entries(folder=target)
            if foreign:
                raise FileExistsError(
                    f"Refusing to overwrite {plan.path}: things a parquet write didn't make appeared "
                    f"during the write ({', '.join(foreign[:5])})"
                )
            os.rename(target, backup)
            backed_up = True
        os.rename(staging, target)
    except BaseException as failure:
        _abort_client_side_write(staged=staged)
        if backed_up:
            if os.path.lexists(target):
                # Not ours: another writer put something there between our two renames.
                raise FileExistsError(
                    f"{plan.path} was written by something else during this write; it was left as it is, "
                    f"and the previous data is at {backup}"
                ) from failure
            try:
                os.rename(backup, target)
            except OSError as restore_failure:
                raise OSError(
                    f"Writing {plan.path} failed ({failure}), and putting the previous data back failed too "
                    f"({restore_failure}): it is at {backup}"
                ) from failure
        raise
    if backed_up:
        try:
            shutil.rmtree(backup)
        except BaseException as cleanup:
            logger.warning(
                "Wrote %s, but the previous data set aside at %s was not removed: %r", plan.path, backup, cleanup
            )
            if isinstance(cleanup, KeyboardInterrupt):
                raise


def _write_client_side_from_table(cur: t.Any, table: str, plan: _ClientWritePlan) -> int:
    """Stage ``table`` as Parquet files and move them into place; returns the rows written."""
    staged = _stage_client_side_write(cur=cur, table=table, plan=plan)
    _commit_client_side_write(staged=staged)
    return staged.rows


class HardchargerDataFrameWriter(_BaseDataFrameWriter["HardchargerSession", "HardchargerDataFrame"]):
    def saveAsTable(
        self,
        name: str,
        format: t.Optional[str] = None,
        mode: t.Optional[str] = None,
        partitionBy: t.Optional[t.Union[str, t.List[str]]] = None,
        **options: OptionalPrimitiveType,
    ) -> HardchargerDataFrameWriter:
        """Saves the DataFrame as a table on the server, as SQLFrame does; with a ``path`` (an
        option or keyword) it also writes the data there as files of ``format`` (default
        parquet), as Spark's ``saveAsTable`` does for a table with a path. The files go to the
        server's file system, or to the client's with ``.option("clientSideWrite", True)``.

        The file write is checked before anything changes, the DataFrame is evaluated once (the
        table and the files hold the same rows), and ``mode("ignore")`` with an existing table
        writes nothing. Client-side, the files are written to a staging folder before the table
        statement and moved into place after it (dropped if the statement fails; if the final
        move fails, the error says the table was already saved). Files the server writes are
        written before the table statement, so if that statement fails, the new file stays. SQLFrame ignores ``.format(...)`` and ``.option("path", ...)`` here, so
        ``df.write.format("parquet").option("path", p).saveAsTable(t)`` used to save the table
        and silently write no files.
        """
        all_options: t.Dict[str, t.Any] = {
            **self.state_options,
            **{k: v for k, v in options.items() if v is not None},
        }
        path = all_options.pop("path", None)
        file_format = format or self._state_format_to_write
        if not path:
            if file_format:
                logger.info(
                    "saveAsTable(%r): format %r has no effect without a path; the table is a Hardcharger table",
                    name,
                    file_format,
                )
            return super().saveAsTable(name=name, mode=mode)

        requested_mode = mode or self._mode
        write_mode = _normalize_mode(mode=None if requested_mode is None else str(requested_mode))
        client_side = _truthy(all_options.pop("clientSideWrite", False))
        session = self._df.session
        plan: t.Optional[_ClientWritePlan] = None
        server_skip = False
        if client_side:
            plan = _plan_client_side_write(
                path=path, mode=write_mode, file_format=file_format, options={**all_options, "partitionBy": partitionBy}
            )
        else:
            if write_mode == "append":
                raise NotImplementedError("Append mode not supported for files the server writes (use clientSideWrite)")
            if partitionBy:
                raise NotImplementedError("partitionBy is not supported for files the server writes")
            _copy_options_sql(options={"format": file_format or "parquet", **all_options})  # validate now
            # The same existence check df.write.parquet(path) makes, before anything changes.
            _, server_skip = self._validate_mode(str(path), write_mode)
        if write_mode == "ignore" and session.catalog.tableExists(name):
            return self
        files_wanted = (plan is not None and not plan.skip) or (plan is None and not server_skip)
        if write_mode == "error" and session.catalog.tableExists(name):
            raise FileExistsError(f"Table {name} already exists (mode error); nothing was written")

        # Evaluate the DataFrame once; the table and the files are both made from that result.
        snapshot = f"sqlframe_hardcharger_save_{uuid.uuid4().hex[:12]}"
        expressions = self._df._get_expressions()
        for expression in expressions[:-1]:
            session._collect(expression)
        session._cur.execute(f"CREATE TEMPORARY TABLE {snapshot} AS {session._to_sql(expressions[-1])}")
        session._cur.fetchall()
        try:
            snapshot_df = session._dataframe_over_table(table_name=snapshot)
            table_mode = "overwrite" if write_mode == "overwrite" else ("append" if write_mode == "append" else None)
            # What can fail for outside reasons (the fetch, the Parquet write, the server's COPY)
            # runs before the table changes. Client-side, the files are staged first and moved
            # into place after the table statement; if that statement fails, they are dropped.
            staged: t.Optional[_StagedWrite] = None
            if plan is not None and files_wanted:
                with session._conn.cursor() as cur:
                    staged = _stage_client_side_write(cur=cur, table=snapshot, plan=plan)
            elif plan is None and files_wanted:
                self._copy_to_server_path(
                    sql=f"SELECT * FROM {snapshot}",
                    path=str(path),
                    options={"format": file_format or "parquet", **all_options},
                )
            try:
                _BaseDataFrameWriter.saveAsTable(snapshot_df.write, name=name, mode=table_mode)
            except BaseException:
                if staged is not None:
                    _abort_client_side_write(staged=staged)
                raise
            if staged is not None:
                try:
                    _commit_client_side_write(staged=staged)
                except BaseException as failure:
                    raise RuntimeError(
                        f"Table {name} was saved ({write_mode}), but moving its files into {staged.plan.path} "
                        f"failed: {failure!r}. Don't simply retry an append: the table already has the rows."
                    ) from failure
                logger.info("Wrote %d row(s) of table %s to %s client-side", staged.rows, name, staged.plan.path)
        finally:
            with contextlib.suppress(Exception):
                session._cur.execute(f"DROP TABLE IF EXISTS {snapshot}")
                session._cur.fetchall()
        return self

    def _copy_to_server_path(self, sql: str, path: str, options: t.Dict[str, t.Any]) -> None:
        self._df.session._collect(f"COPY ({sql}) TO {_quote_literal(path)} ({_copy_options_sql(options=options)})")

    def _write(self, path: str, mode: t.Optional[str], **options):  # type: ignore
        client_side = _truthy(options.pop("clientSideWrite", False))
        if client_side:
            plan = _plan_client_side_write(
                path=path, mode=mode, file_format=options.pop("format", None), options=options
            )
            if plan.skip:
                return
            self._write_client_side(plan=plan)
            return
        mode, skip = self._validate_mode(path, mode)
        if skip:
            return
        if mode == "append":
            raise NotImplementedError("Append mode not supported")
        if options.get("partitionBy") is None:
            options.pop("partitionBy", None)
        expressions = self._df._get_expressions()
        for expression in expressions[:-1]:
            self._df.session._collect(expression)
        sql = self._df.session._to_sql(expressions[-1])
        self._copy_to_server_path(sql=sql, path=path, options=options)

    def _write_client_side(self, plan: _ClientWritePlan) -> None:
        """Materialize the DataFrame on the server as a temporary table, then write it on the
        client (see :func:`_write_client_side_from_table`). The table is dropped afterwards; a
        failure to drop it (a session that ended) doesn't undo a finished write."""
        session = self._df.session
        expressions = self._df._get_expressions()
        for expression in expressions[:-1]:
            session._collect(expression)
        sql = session._to_sql(expressions[-1])
        result_table = f"sqlframe_hardcharger_write_{uuid.uuid4().hex[:12]}"
        started = time.perf_counter()
        # A dedicated cursor, as ingest() uses, so the session's cursor is left alone.
        with session._conn.cursor() as cur:
            cur.execute(f"CREATE TEMPORARY TABLE {result_table} AS {sql}")
            cur.fetchall()
            try:
                rows = _write_client_side_from_table(cur=cur, table=result_table, plan=plan)
            finally:
                with contextlib.suppress(Exception):
                    cur.execute(f"DROP TABLE IF EXISTS {result_table}")
                    cur.fetchall()
        logger.info("Wrote %d row(s) to %s client-side in %.2fs", rows, plan.path, time.perf_counter() - started)
