"""Integration tests for the client-side bulk-ingest fast path behind
spark.read.json()/csv()/parquet() with client-local files."""

import json

import pyarrow as pa
import pyarrow.parquet as pa_parquet
import pytest

from sqlframe_hardcharger import functions as F
from sqlframe_hardcharger import readwriter


class TestReadLocalFiles:
    """spark.read.* against files that exist on the client filesystem should
    parse them locally with pyarrow and bulk-ingest into a session-scoped
    temporary table — no server-side filesystem access involved."""

    def test_read_json_local_file(self, session, tmp_path):
        f = tmp_path / "people.jsonl"
        f.write_text(data='{"id": 1, "name": "Alice"}\n{"id": 2, "name": "Bob"}\n')

        df = session.read.json(str(f))
        result = sorted(df.collect(), key=lambda row: row.id)

        assert len(result) == 2
        assert result[0].name == "Alice"

    def test_read_json_glob(self, session, tmp_path):
        (tmp_path / "part_1.jsonl").write_text(data='{"id": 1}\n')
        (tmp_path / "part_2.jsonl").write_text(data='{"id": 2}\n')

        df = session.read.json(str(tmp_path / "part_*.jsonl"))

        assert df.count() == 2

    def test_read_json_nested(self, session, tmp_path):
        f = tmp_path / "nested.jsonl"
        f.write_text(data='{"id": 1, "tags": ["a", "b"], "info": {"city": "NYC"}}\n')

        df = session.read.json(str(f))
        row = df.collect()[0]

        assert row.tags == ["a", "b"]

    def test_read_csv_local_file_with_header(self, session, tmp_path):
        f = tmp_path / "people.csv"
        f.write_text(data="id,name\n1,Alice\n2,Bob\n")

        df = session.read.csv(str(f), header=True)
        result = sorted(df.collect(), key=lambda row: row.id)

        assert len(result) == 2
        assert result[1].name == "Bob"

    def test_read_csv_keeps_column_case(self, session, tmp_path):
        """Column names keep the file's spelling (as sqlframe's DuckDB reader does), and stay
        case-insensitive to refer to."""
        f = tmp_path / "mixed_case.csv"
        f.write_text(data="UPPER_NAME,MixedCase,lower_name\n1,2,3\n")

        df = session.read.csv(str(f), header=True)

        assert df.columns == ["UPPER_NAME", "MixedCase", "lower_name"]
        assert [field.name for field in df.schema.fields] == df.columns
        assert df.collect()[0].asDict() == {"UPPER_NAME": 1, "MixedCase": 2, "lower_name": 3}
        assert df.select("upper_name", "MIXEDCASE").collect()[0] == (1, 2)

    def test_read_parquet_local_file(self, session, tmp_path):
        f = tmp_path / "people.parquet"
        pa_parquet.write_table(table=pa.table(data={"id": [1, 2, 3]}), where=f)

        df = session.read.parquet(str(f))

        assert df.count() == 3

    def test_local_parquet_read_works_as_a_temp_view(self, session, tmp_path):
        """A client-local parquet/CSV read has a concrete schema: createOrReplaceTempView() on
        it works (a lazy SELECT * broke it)."""
        f = tmp_path / "view.parquet"
        pa_parquet.write_table(table=pa.table(data={"id": [1, 2], "name": ["a", "b"]}), where=f)

        session.read.parquet(str(f)).createOrReplaceTempView("parquet_view")

        assert [row.name for row in session.sql("SELECT name FROM parquet_view WHERE id = 1").collect()] == ["a"]

    def test_read_with_schema_casts(self, session, tmp_path):
        f = tmp_path / "typed.jsonl"
        f.write_text(data='{"id": 1, "score": 9}\n')

        df = session.read.json(str(f), schema="id INT, score DOUBLE")
        row = df.collect()[0]

        assert row.id == 1
        assert isinstance(row.score, float)

    def test_read_load_api(self, session, tmp_path):
        f = tmp_path / "load.jsonl"
        f.write_text(data='{"id": 42}\n')

        df = session.read.load(path=str(f), format="json")

        assert df.collect()[0].id == 42

    def test_dataframe_operations_after_local_read(self, session, tmp_path):
        f = tmp_path / "ops.jsonl"
        f.write_text(data='{"grp": "a", "v": 1}\n{"grp": "a", "v": 2}\n{"grp": "b", "v": 3}\n')

        df = session.read.json(str(f))
        counts = {row.grp: row["count"] for row in df.groupBy("grp").count().collect()}

        assert counts == {"a": 2, "b": 1}

    def test_local_read_uses_temporary_table(self, session, tmp_path):
        """The materialized table must be temporary — not visible in the
        server's persistent catalog."""
        f = tmp_path / "tempcheck.jsonl"
        f.write_text(data='{"id": 1}\n')

        df = session.read.json(str(f))
        assert df.count() == 1

        rows = session.sql(
            "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'sqlframe_hardcharger_read_%' AND table_type = 'BASE TABLE'"
        ).collect()
        assert rows == []

    def test_json_document_mode(self, session, tmp_path):
        """jsonDocument=True ships raw document strings into a single JSON
        column with no client-side parsing — the route for document-shaped
        data whose typed schema explodes."""
        f = tmp_path / "forms.jsonl"
        f.write_text(
            data='{"id": 1, "patient": {"name": "Alice", "scores": [9, 7]}}\n'
            '{"id": 2, "patient": {"name": "Bob"}, "extra_field_only_here": true}\n'
        )

        df = session.read.option("jsonDocument", True).json(str(f))

        assert df.columns == ["json"]
        assert df.count() == 2

        # The column must be queryable with DuckDB JSON functions server-side.
        df.createOrReplaceTempView("json_docs")
        rows = session.sql(
            "SELECT CAST(json_extract_string(json, '$.patient.name') AS VARCHAR) AS name FROM json_docs ORDER BY name"
        ).collect()
        assert [row.name for row in rows] == ["Alice", "Bob"]

    def test_json_document_mode_typed_extraction(self, session, tmp_path):
        """The documented follow-up: selectively type fields with the standard
        PySpark idiom — get_json_object + cast (translated to DuckDB's JSON
        functions by sqlglot)."""
        from sqlframe_hardcharger import functions as F

        f = tmp_path / "typed_docs.jsonl"
        f.write_text(data='{"id": 7, "patient": {"age": 66}}\n{"id": 8, "patient": {"age": 41}}\n')

        df = session.read.option("jsonDocument", True).json(str(f))
        typed = df.select(
            F.get_json_object(df["json"], "$.id").cast("int").alias("id"),
            F.get_json_object(df["json"], "$.patient.age").cast("int").alias("age"),
        ).where("age > 50")
        rows = typed.collect()

        assert len(rows) == 1
        assert rows[0].id == 7
        assert rows[0].age == 66

    def test_json_document_full_customer_flow(self, session, tmp_path):
        """The end-to-end documented pattern: jsonDocument read -> persist raw
        with saveAsTable -> typed CTAS via spark.sql().collect() -> plain SQL
        against the typed table. Exercises session.sql()'s self-healing table
        registration (tables created via raw SQL are unknown to sqlframe's
        qualifier until introspected)."""
        f = tmp_path / "flow_docs.jsonl"
        f.write_text(
            data='{"_id": {"_oid": "a1"}, "finalized": true, "createdat": {"_date": "2026-01-01T10:00:00Z"}}\n'
            '{"_id": {"_oid": "b2"}, "finalized": false, "createdat": {"_date": "2026-01-02T11:00:00Z"}}\n'
        )

        df = session.read.option("jsonDocument", True).json(str(f))
        df.write.mode("overwrite").saveAsTable("flow_raw")

        session.sql(
            "CREATE OR REPLACE TABLE flow_typed AS "
            "SELECT get_json_object(json, '$._id._oid') AS form_id, "
            "CAST(get_json_object(json, '$.finalized') AS BOOLEAN) AS finalized, "
            "CAST(get_json_object(json, '$.createdat._date') AS TIMESTAMP) AS created_at, "
            "json AS raw "
            "FROM flow_raw"
        ).collect()

        rows = session.sql(
            "SELECT finalized, COUNT(*) AS n FROM flow_typed GROUP BY finalized ORDER BY finalized"
        ).collect()
        assert [(row.finalized, row.n) for row in rows] == [(False, 1), (True, 1)]
        assert session.table("flow_typed").where("finalized").count() == 1

    def test_json_document_mode_with_schema_raises(self, session, tmp_path):
        import pytest

        f = tmp_path / "docs.jsonl"
        f.write_text(data='{"id": 1}\n')

        with pytest.raises(ValueError, match="jsonDocument"):
            session.read.option("jsonDocument", True).json(str(f), schema="id INT")

    def test_json_document_mode_missing_path_raises(self, session, tmp_path):
        import pytest

        with pytest.raises(FileNotFoundError, match="jsonDocument"):
            session.read.option("jsonDocument", True).json(str(tmp_path / "nope.jsonl"))

    def test_server_side_read_opt_out(self, session, tmp_path):
        """serverSideRead=True must bypass the client-side path and generate a
        server-side read_json() (the test server shares this filesystem, so it
        still succeeds — the point is it goes through SQL)."""
        f = tmp_path / "serverside.jsonl"
        f.write_text(data='{"id": 7}\n')

        df = session.read.option("serverSideRead", True).json(str(f))

        assert df.collect()[0].id == 7

    def test_missing_local_path_falls_back_to_server_side(self, session, tmp_path):
        """A path that does not exist client-side falls back to server-side
        read_json() — here that also fails (shared filesystem), but with the
        server's error, proving the fallback engaged rather than a client
        FileNotFoundError."""
        import pytest

        with pytest.raises(Exception) as excinfo:
            session.read.json(str(tmp_path / "does_not_exist.jsonl")).collect()
        assert "does_not_exist" in str(excinfo.value)


class TestReadJsonSparkCompatibleSchema:
    """spark.read.json() must produce one typed column per top-level key with
    Spark's inference semantics, while staying loadable for document-shaped
    data by collapsing oversized nested subtrees to JSON columns."""

    def test_columns_expand_like_spark(self, session, tmp_path):
        f = tmp_path / "forms.jsonl"
        f.write_text(
            data='{"_id": {"_oid": "a1"}, "createdat": {"_date": "2026-01-01"}, "finalized": true, "n": 1}\n'
            '{"_id": {"_oid": "b2"}, "finalized": false, "n": 2.5, "tags": ["x"]}\n'
        )

        df = session.read.json(str(f))

        assert df.columns == ["_id", "createdat", "finalized", "n", "tags"]
        field_types = {field.name: field.dataType.simpleString() for field in df.schema.fields}
        assert field_types == {
            "_id": "struct<_oid:string>",
            "createdat": "struct<_date:string>",
            "finalized": "boolean",
            "n": "double",
            "tags": "array<string>",
        }
        rows = sorted(df.collect(), key=lambda row: row.n)
        assert rows[0]._id._oid == "a1"
        assert rows[0].createdat._date == "2026-01-01"
        assert rows[1].createdat is None
        assert rows[1].tags == ["x"]
        assert df.where(df["finalized"]).select(df["_id"]["_oid"].alias("oid")).collect()[0].oid == "a1"

    def test_type_conflicts_fall_back_to_string_like_spark(self, session, tmp_path):
        f = tmp_path / "conflict.jsonl"
        f.write_text(data='{"id": 1, "v": {"k": 1}, "arr": [1]}\n{"id": 2, "v": "plain", "arr": [{"z": 1}]}\n')

        df = session.read.json(str(f))

        field_types = {field.name: field.dataType.simpleString() for field in df.schema.fields}
        assert field_types == {"arr": "array<string>", "id": "bigint", "v": "string"}
        rows = sorted(df.collect(), key=lambda row: row.id)
        assert rows[0].v == '{"k":1}'
        assert rows[1].v == "plain"
        assert rows[1].arr == ['{"z":1}']

    def test_oversized_nested_subtree_collapses_to_json(self, session, tmp_path):
        f = tmp_path / "wide.jsonl"
        wide = {f"field_{i}": i for i in range(30)}
        f.write_text(data=json.dumps(obj={"id": 1, "small": {"a": 1}, "details": {"sections": [wide, wide]}}) + "\n")

        df = session.read.option("maxNestedFields", 10).json(str(f))

        field_types = {field.name: field.dataType.simpleString() for field in df.schema.fields}
        assert field_types["small"] == "struct<a:bigint>"
        assert field_types["details"] == "string"  # DuckDB JSON surfaces as a string type
        row = df.select(F.get_json_object(df["details"], "$.sections[1].field_29").alias("v")).collect()[0]
        assert row.v == "29"

    def test_budget_disabled_expands_everything(self, session, tmp_path):
        f = tmp_path / "deep.jsonl"
        f.write_text(data=json.dumps(obj={"d": {"s": [{f"f{i}": i for i in range(30)}]}}) + "\n")

        df = session.read.option("maxNestedFields", None).json(str(f))

        assert df.schema.fields[0].dataType.simpleString().startswith("struct<s:array<struct<f0:bigint")

    def test_explicit_schema_with_nested_types(self, session, tmp_path):
        f = tmp_path / "typed.jsonl"
        f.write_text(data='{"id": "7", "meta": {"score": 1}, "extra": "ignored"}\n')

        df = session.read.json(str(f), schema="id INT, meta STRUCT<score: DOUBLE>")

        assert df.columns == ["id", "meta"]
        row = df.collect()[0]
        assert row.id == 7
        assert row.meta.score == 1.0

    def test_filename_and_sampling_options(self, session, tmp_path):
        f = tmp_path / "sampled.jsonl"
        f.write_text(data="".join(json.dumps(obj={"i": n}) + "\n" for n in range(100)))

        df = session.read.option("filename", True).option("samplingRatio", 0.5).json(str(f))

        assert df.columns == ["i", "filename"]
        assert df.count() == 100
        assert df.select("filename").distinct().collect()[0].filename == str(f)

    def test_multiline_array_file(self, session, tmp_path):
        f = tmp_path / "array.json"
        f.write_text(data='[{"id": 1, "n": {"x": "a"}}, {"id": 2}]')

        df = session.read.option("multiLine", True).json(str(f))

        assert sorted(row.id for row in df.collect()) == [1, 2]

    def test_case_colliding_keys_raise(self, session, tmp_path):
        f = tmp_path / "case.jsonl"
        f.write_text(data='{"id": 1, "ID": 2}\n')

        with pytest.raises(ValueError, match="differ only in case"):
            session.read.json(str(f))

    def test_json_read_does_not_break_information_schema_queries(self, session, tmp_path):
        """Registering the typed table's schema switches sqlglot to strict
        validation; unrelated tables (temp or information_schema) must still
        self-heal via DESCRIBE introspection."""
        f = tmp_path / "strict.jsonl"
        f.write_text(data='{"id": 1}\n')
        session.read.json(str(f)).count()

        rows = session.sql(
            "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'sqlframe_hardcharger_read_%'"
        ).collect()
        assert rows and all("_raw" not in row.table_name for row in rows)

    def test_multi_file_read_streams_in_many_batches(self, session, tmp_path, monkeypatch):
        """Files are streamed to the server batch by batch (a 13 x 1 GB glob hung
        sqlframe-gizmosql 1.6.0, which held everything in client memory first).
        Tiny batches must still yield every row, typed, in one table."""
        monkeypatch.setattr(target=readwriter, name="_JSON_DOCUMENT_BATCH_CHARS", value=64)
        for n in range(4):
            (tmp_path / f"part_{n}.jsonl").write_text(
                data="".join(json.dumps(obj={"file": n, "i": i, "info": {"ok": i % 2 == 0}}) + "\n" for i in range(25))
            )

        df = session.read.option("filename", True).json(str(tmp_path / "part_*.jsonl"))

        assert df.columns == ["file", "i", "info", "filename"]
        assert df.count() == 100
        assert df.select("filename").distinct().count() == 4
        assert df.where(F.col("info.ok")).count() == 52

    def test_multi_file_document_mode_streams_in_many_batches(self, session, tmp_path, monkeypatch):
        monkeypatch.setattr(target=readwriter, name="_JSON_DOCUMENT_BATCH_CHARS", value=64)
        for n in range(3):
            (tmp_path / f"doc_{n}.jsonl").write_text(
                data="".join(json.dumps(obj={"n": n, "i": i}) + "\n" for i in range(20))
            )

        df = session.read.option("jsonDocument", True).json(str(tmp_path / "doc_*.jsonl"))

        assert df.columns == ["json"]
        assert df.count() == 60

    def test_malformed_json_raises_decode_error_and_leaves_no_table(self, session, tmp_path, monkeypatch):
        monkeypatch.setattr(target=readwriter, name="_JSON_DOCUMENT_BATCH_CHARS", value=16)
        f = tmp_path / "bad.jsonl"
        f.write_text(data='{"id": 1}\n{"id": 2}\n{"id": \n')
        before = {
            row[0]
            for row in session._cur.execute(
                "SELECT table_name FROM duckdb_tables() WHERE table_name LIKE 'sqlframe_hardcharger_read_%'"
            ).fetchall()
        }

        with pytest.raises(json.JSONDecodeError):
            session.read.json(str(f))

        after = {
            row[0]
            for row in session._cur.execute(
                "SELECT table_name FROM duckdb_tables() WHERE table_name LIKE 'sqlframe_hardcharger_read_%'"
            ).fetchall()
        }
        assert after == before

    def test_local_read_keeps_file_order(self, session, tmp_path, monkeypatch):
        """Client-local reads upload as one ordered stream by default, so the
        DataFrame keeps the file's row order across many batches, as Spark's
        does."""
        monkeypatch.setattr(target=readwriter, name="_JSON_DOCUMENT_BATCH_CHARS", value=256)
        f = tmp_path / "ordered.jsonl"
        f.write_text(data="".join(json.dumps(obj={"i": i}) + "\n" for i in range(5_000)))
        csv = tmp_path / "ordered.csv"
        csv.write_text(data="i\n" + "".join(f"{i}\n" for i in range(5_000)))

        assert [row.i for row in session.read.json(str(f)).collect()] == list(range(5_000))
        assert [row.i for row in session.read.csv(str(csv), header=True).collect()] == list(range(5_000))

    def test_ingest_parts_option_reads_every_row(self, session, tmp_path, monkeypatch):
        monkeypatch.setattr(target=readwriter, name="_JSON_DOCUMENT_BATCH_CHARS", value=256)
        f = tmp_path / "parts.jsonl"
        f.write_text(data="".join(json.dumps(obj={"i": i}) + "\n" for i in range(5_000)))

        df = session.read.option("ingestParts", 8).json(str(f))

        assert sorted(row.i for row in df.collect()) == list(range(5_000))

    def test_get_json_object_returns_bare_strings_like_spark(self, session, tmp_path):
        f = tmp_path / "gjo.jsonl"
        f.write_text(data='{"id": 1, "doc": {"code": "FORM-1", "n": 2, "obj": {"k": "v"}}}\n')

        df = session.read.option("maxNestedFields", 1).json(str(f))  # doc -> JSON column

        row = df.select(
            F.get_json_object(df["doc"], "$.code").alias("code"),
            F.get_json_object(df["doc"], "$.n").alias("n"),
            F.get_json_object(df["doc"], "$.obj").alias("obj"),
            F.get_json_object(df["doc"], "$.missing").alias("missing"),
        ).collect()[0]
        assert (row.code, row.n, row.obj, row.missing) == ("FORM-1", "2", '{"k":"v"}', None)


@pytest.fixture
def fresh_session(session, hc_connect_kwargs):
    """A second, brand-new session (its own catalog, its own server session); the shared one is
    the process singleton again afterwards."""
    from sqlframe.base.session import _BaseSession

    from sqlframe_hardcharger import HardchargerSession
    from sqlframe_hardcharger.connect import HardchargerConnection

    _BaseSession._instance = None
    fresh = HardchargerSession(conn=HardchargerConnection(**hc_connect_kwargs))
    yield fresh
    fresh._conn.close()
    _BaseSession._instance = session


def test_qualified_table_first_then_local_json_read(fresh_session, tmp_path):
    """sqlglot 30.22 regression (the reason sqlframe-gizmosql capped sqlglot below 30.22): a
    session whose first query names a schema-qualified table, such as information_schema.tables,
    fixes the catalog's nesting depth at 2, and a client-local spark.read.json() then failed with
    "must match the schema's nesting level"."""
    fresh_session.sql("SELECT table_name FROM information_schema.tables").collect()
    f = tmp_path / "after_qualified.jsonl"
    f.write_text(data='{"id": 1, "name": "Alice"}\n')

    df = fresh_session.read.json(str(f))

    assert [(row.id, row.name) for row in df.collect()] == [(1, "Alice")]


def _write_id_keyed_forms(path, forms=20, keys=40):
    """JSONL like IQVIA's patient forms: `attribute` is keyed by ids unique to each document."""
    with open(path, "w") as f:
        for n in range(forms):
            attribute = {
                f"form{n}_attribute_{i}": {"attributename": f"attribute_{i % 5}", "textvalue": str(i)}
                for i in range(keys)
            }
            f.write(
                json.dumps(obj={"_id": {"_oid": f"form{n}"}, "form_details": {"attribute": attribute, "code": "c"}})
                + "\n"
            )


class TestReadJsonMaps:
    """Objects whose keys are data (ids) come back as MAPs, as DuckDB's read_json infers them,
    instead of a struct with a field per id that grows with every document."""

    def test_id_keyed_object_is_inferred_as_a_map(self, session, tmp_path):
        f = tmp_path / "forms.jsonl"
        _write_id_keyed_forms(path=f)

        df = session.read.json(str(f))

        details = {field.name: field for field in df.schema.fields}["form_details"].dataType
        attribute_type = {field.name: field.dataType for field in details.fields}["attribute"]
        assert attribute_type.simpleString() == "map<string, struct<attributename:string, textvalue:string>>"
        rows = (
            df.select(
                df["_id"]["_oid"].alias("form_id"),
                F.size(df["form_details"]["attribute"]).alias("n"),
                df["form_details"]["attribute"]["form2_attribute_7"]["textvalue"].alias("v"),
            )
            .orderBy("form_id")
            .collect()
        )
        assert sorted((row.form_id, row.n) for row in rows) == sorted((f"form{n}", 40) for n in range(20))
        assert {row.form_id: row.v for row in rows if row.v is not None} == {"form2": "7"}

    def test_map_entries_unnest_to_rows(self, session, tmp_path):
        f = tmp_path / "forms.jsonl"
        _write_id_keyed_forms(path=f)

        df = session.read.json(str(f))
        # (F.explode() of the map itself into key/value columns is SQLFrame's DuckDB translation,
        # which writes SQL DuckDB refuses; explode its values or entries instead.)
        values = df.select(F.explode(F.map_values(df["form_details"]["attribute"])).alias("value"))
        named = values.select(values["value"]["attributename"].alias("name"))
        by_name = named.groupBy("name").count().orderBy("name").collect()
        keys = df.select(F.explode(F.map_keys(df["form_details"]["attribute"])).alias("key"))

        assert [(row.name, row["count"]) for row in by_name] == [(f"attribute_{i}", 160) for i in range(5)]
        assert keys.where(keys["key"] == "form19_attribute_39").count() == 1
        entries = df.select(F.explode(F.map_entries(df["form_details"]["attribute"])).alias("entry"))
        entry = entries.where(entries["entry"]["key"] == "form3_attribute_12").collect()[0].entry
        assert (entry["key"], entry["value"]["textvalue"]) == ("form3_attribute_12", "12")

    def test_threshold_none_keeps_sparks_struct(self, session, tmp_path):
        f = tmp_path / "forms.jsonl"
        _write_id_keyed_forms(path=f, forms=3, keys=5)

        df = session.read.option("mapInferenceThreshold", None).option("maxNestedFields", None).json(str(f))
        details = {field.name: field for field in df.schema.fields}["form_details"].dataType
        attribute_type = {field.name: field.dataType for field in details.fields}["attribute"]

        assert attribute_type.simpleString().startswith("struct<form0_attribute_0:struct<")
        assert len(attribute_type.fields) == 15

    def test_reader_schema_with_a_map_from_spark_json(self, session, tmp_path):
        from sqlframe_hardcharger.types import StructType

        f = tmp_path / "forms.jsonl"
        _write_id_keyed_forms(path=f, forms=2, keys=3)
        schema_json = {
            "type": "struct",
            "fields": [
                {"name": "_id", "type": {"type": "struct", "fields": [{"name": "_oid", "type": "string"}]}},
                {
                    "name": "form_details",
                    "type": {
                        "type": "struct",
                        "fields": [
                            {
                                "name": "attribute",
                                "type": {
                                    "type": "map",
                                    "keyType": "string",
                                    "valueType": {
                                        "type": "struct",
                                        "fields": [{"name": "textvalue", "type": "string"}],
                                    },
                                    "valueContainsNull": True,
                                },
                            }
                        ],
                    },
                },
            ],
        }

        df = session.read.schema(StructType.fromJson(schema_json)).json(str(f))

        assert [field.name for field in df.schema.fields] == ["_id", "form_details"]
        rows = df.select(F.size(df["form_details"]["attribute"]).alias("n")).collect()
        assert [row.n for row in rows] == [3, 3]

    def test_reader_schema_ddl_string_and_json_argument_wins(self, session, tmp_path):
        f = tmp_path / "people.jsonl"
        f.write_text(data='{"id": 1, "name": "Alice"}\n')

        assert session.read.schema("id BIGINT").json(str(f)).columns == ["id"]
        assert session.read.schema("id BIGINT").json(str(f), schema="name STRING").columns == ["name"]
        with pytest.raises(TypeError, match="StructType or string"):
            session.read.schema(1)


class TestReaderSchemaNames:
    """A StructType schema keeps every nested field, whatever its name (MongoDB's $oid, JSON-LD's
    @type, hyphens, spaces, reserved words), in a struct and inside a MAP value."""

    NAMES = ["$oid", "@type", "a-b", "a.b", "text value", "select", "#text"]

    def test_every_declared_field_comes_back(self, session, tmp_path):
        from sqlframe_hardcharger.types import MapType, StringType, StructField, StructType

        inner = StructType(fields=[StructField(name=name, dataType=StringType()) for name in self.NAMES])
        schema = StructType(
            fields=[
                StructField(name="o", dataType=inner),
                StructField(name="m", dataType=MapType(keyType=StringType(), valueType=inner)),
            ]
        )
        values = {name: f"v{i}" for i, name in enumerate(self.NAMES)}
        f = tmp_path / "names.jsonl"
        f.write_text(data=json.dumps(obj={"o": values, "m": {"k": values}}) + "\n")

        row = session.read.schema(schema).json(str(f)).collect()[0]

        assert {name: row.o[name] for name in self.NAMES} == values
        assert {name: row.m["k"][name] for name in self.NAMES} == values

    def test_an_empty_schema_is_refused_not_inferred(self, session, tmp_path):
        from sqlframe_hardcharger.types import StructType

        f = tmp_path / "a.jsonl"
        f.write_text(data='{"a": 1}\n')
        with pytest.raises(ValueError, match="no fields"):
            session.read.schema(StructType()).json(str(f))


class TestSizeOfMapsAndArrays:
    def test_size_is_signed_and_works_on_maps_and_empty_arrays(self, session, tmp_path):
        f = tmp_path / "s.jsonl"
        f.write_text(data='{"id": 1, "a": [1, 2, 3], "m": {"k": 1}}\n{"id": 2, "a": [], "m": {}}\n')
        df = session.read.schema("id BIGINT, a ARRAY<BIGINT>, m MAP<STRING, BIGINT>").json(str(f))

        sized = df.select(
            "id",
            (F.size("a") - 1).alias("last_index"),
            (F.size("a") - F.size("m")).alias("difference"),
            F.size("m").alias("entries"),
        ).orderBy("id")

        assert [tuple(row) for row in sized.collect()] == [(1, 2, 2, 1), (2, -1, 0, 0)]
        assert {field.name: field.dataType.simpleString() for field in sized.schema.fields}["entries"] == "bigint"


def test_only_empty_objects_give_a_frame_with_no_columns(session, tmp_path):
    f = tmp_path / "empty.jsonl"
    f.write_text(data='{"a": {}}\n{"a": {}, "b": {}}\n')

    df = session.read.json(str(f))  # Spark drops every field: no columns, and no error

    assert [column for column in df.columns if column] == []
