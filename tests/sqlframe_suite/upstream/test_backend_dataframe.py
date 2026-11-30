# Vendored from eakmanrq/sqlframe v4.11.1 (13a515e) tests/integration/engines/duck/test_duckdb_dataframe.py by
# scripts/vendor_sqlframe_suite.py: mechanical rewrites only (see that script). Don't edit;
# re-run the script. Upstream license: MIT.
import datetime
import warnings

import pytest

from sqlframe.base import types
from tests.sqlframe_suite.compat import DuckDBDataFrame, DuckDBSession
from tests.sqlframe_suite.compat import functions as F



@pytest.fixture()
def duckdb_datatypes(hardcharger_session: DuckDBSession) -> DuckDBDataFrame:
    return hardcharger_session.createDataFrame(
        [
            (
                1,
                2.0,
                "foo",
                {"a": 1},
                [types.Row(a=1, b=2)],
                [1, 2, 3],
                types.Row(a=1),
                datetime.date(2022, 1, 1),
                datetime.datetime(2022, 1, 1, 0, 0, 0),
                datetime.datetime(2022, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc),
                True,
            )
        ],
        [
            "bigint_col",
            "double_col",
            "string_col",
            "map<string,bigint>_col",
            "array<struct<a:bigint,b:bigint>>",
            "array<bigint>_col",
            "struct<a:bigint>_col",
            "date_col",
            "timestampntz_col",
            "timestamptz_col",
            "boolean_col",
        ],
    )


def test_print_schema_basic(hardcharger_employee: DuckDBDataFrame, capsys):
    hardcharger_employee.printSchema()
    captured = capsys.readouterr()
    assert (
        captured.out.strip()
        == """
root
 |-- employee_id: int (nullable = true)
 |-- fname: string (nullable = true)
 |-- lname: string (nullable = true)
 |-- age: int (nullable = true)
 |-- store_id: int (nullable = true)""".strip()
    )


def test_print_schema_nested(duckdb_datatypes: DuckDBDataFrame, capsys):
    duckdb_datatypes.printSchema()
    captured = capsys.readouterr()
    assert (
        captured.out.strip()
        == """
root
 |-- bigint_col: bigint (nullable = true)
 |-- double_col: double (nullable = true)
 |-- string_col: string (nullable = true)
 |-- map<string,bigint>_col: map<string, bigint> (nullable = true)
 |    |-- key: string (nullable = true)
 |    |-- value: bigint (nullable = true)
 |-- array<struct<a:bigint,b:bigint>>: array<struct<a: bigint, b: bigint>> (nullable = true)
 |    |-- element: struct<a: bigint, b: bigint> (nullable = true)
 |    |    |-- a: bigint (nullable = true)
 |    |    |-- b: bigint (nullable = true)
 |-- array<bigint>_col: array<bigint> (nullable = true)
 |    |-- element: bigint (nullable = true)
 |-- struct<a:bigint>_col: struct<a: bigint> (nullable = true)
 |    |-- a: bigint (nullable = true)
 |-- date_col: date (nullable = true)
 |-- timestampntz_col: timestamp_ntz (nullable = true)
 |-- timestamptz_col: timestamp (nullable = true)
 |-- boolean_col: boolean (nullable = true)""".strip()
    )


def test_schema(hardcharger_employee: DuckDBDataFrame):
    assert hardcharger_employee.schema == types.StructType(
        [
            types.StructField(
                "employee_id",
                types.IntegerType(),
            ),
            types.StructField(
                "fname",
                types.StringType(),
            ),
            types.StructField(
                "lname",
                types.StringType(),
            ),
            types.StructField(
                "age",
                types.IntegerType(),
            ),
            types.StructField(
                "store_id",
                types.IntegerType(),
            ),
        ]
    )


def test_schema_nested(duckdb_datatypes: DuckDBDataFrame):
    assert isinstance(duckdb_datatypes.schema, types.StructType)
    struct_fields = list(duckdb_datatypes.schema)
    assert len(struct_fields) == 11
    assert struct_fields[0].name == "bigint_col"
    assert struct_fields[0].dataType == types.LongType()
    assert struct_fields[1].name == "double_col"
    assert struct_fields[1].dataType == types.DoubleType()
    assert struct_fields[2].name == "string_col"
    assert struct_fields[2].dataType == types.StringType()
    assert struct_fields[3].name == "map<string,bigint>_col"
    assert struct_fields[3].dataType == types.MapType(
        types.StringType(),
        types.LongType(),
    )
    assert struct_fields[4].name == "array<struct<a:bigint,b:bigint>>"
    assert struct_fields[4].dataType == types.ArrayType(
        types.StructType(
            [
                types.StructField(
                    "a",
                    types.LongType(),
                ),
                types.StructField(
                    "b",
                    types.LongType(),
                ),
            ]
        ),
    )
    assert struct_fields[5].name == "array<bigint>_col"
    assert struct_fields[5].dataType == types.ArrayType(
        types.LongType(),
    )
    assert struct_fields[6].name == "struct<a:bigint>_col"
    assert struct_fields[6].dataType == types.StructType(
        [
            types.StructField(
                "a",
                types.LongType(),
            ),
        ]
    )
    assert struct_fields[7].name == "date_col"
    assert struct_fields[7].dataType == types.DateType()
    assert struct_fields[8].name == "timestampntz_col"
    assert struct_fields[8].dataType == types.TimestampNTZType()
    assert struct_fields[9].name == "timestamptz_col"
    assert struct_fields[9].dataType == types.TimestampType()
    assert struct_fields[10].name == "boolean_col"
    assert struct_fields[10].dataType == types.BooleanType()


# https://github.com/eakmanrq/sqlframe/issues/112
def test_reserved_word(hardcharger_session: DuckDBSession):
    df = hardcharger_session.createDataFrame(
        [("2024-01-01", "2024-05-05"), ("2024-05-21", "2024-12-05")],
        ["start", "end"],
    )
    assert df.collect() == [
        types.Row(start="2024-01-01", end="2024-05-05"),
        types.Row(start="2024-05-21", end="2024-12-05"),
    ]


@pytest.mark.parametrize(
    ("name", "remaining"),
    [
        ("UPPER_NAME", "MixedCase"),
        ("upper_name", "MixedCase"),
        ("UpPeR_nAmE", "MixedCase"),
        ("MixedCase", "UPPER_NAME"),
        ("mixedcase", "UPPER_NAME"),
    ],
)
def test_drop_mixed_case_column_by_name(hardcharger_session: DuckDBSession, name: str, remaining: str):
    df = hardcharger_session.createDataFrame([(1, 2)], ["UPPER_NAME", "MixedCase"])

    assert df.columns == ["UPPER_NAME", "MixedCase"]
    dropped = df.drop(name)
    assert dropped.columns == [remaining]
    assert dropped.collect()[0].asDict() == {remaining: 2 if remaining == "MixedCase" else 1}


def test_drop_mixed_case_column_after_posexplode(hardcharger_session: DuckDBSession):
    df = hardcharger_session.createDataFrame([(2, [10, 20])], ["Num_Lines", "lines"])
    exploded = df.select("*", F.posexplode("lines").alias("Line_Pos", "Line_Val"))

    dropped = exploded.drop("Num_Lines")
    assert dropped.columns == ["lines", "Line_Pos", "Line_Val"]
    assert dropped.collect() == [
        types.Row(lines=[10, 20], Line_Pos=0, Line_Val=10),
        types.Row(lines=[10, 20], Line_Pos=1, Line_Val=20),
    ]


def test_to_arrow(hardcharger_employee: DuckDBDataFrame):
    arrow_table = hardcharger_employee.toArrow()
    assert arrow_table.num_rows == 5
    assert arrow_table.num_columns == 5
    assert arrow_table.column_names == [
        "employee_id",
        "fname",
        "lname",
        "age",
        "store_id",
    ]
    assert arrow_table.column(0).to_pylist() == [1, 2, 3, 4, 5]
    assert arrow_table.column(1).to_pylist() == ["Jack", "John", "Kate", "Claire", "Hugo"]
    assert arrow_table.column(2).to_pylist() == [
        "Shephard",
        "Locke",
        "Austen",
        "Littleton",
        "Reyes",
    ]
    assert arrow_table.column(3).to_pylist() == [37, 65, 37, 27, 29]
    assert arrow_table.column(4).to_pylist() == [1, 1, 2, 2, 100]


@pytest.mark.parametrize("batch_size", [None, 1])
def test_to_arrow_does_not_copy_dbapi_result(hardcharger_employee: DuckDBDataFrame, batch_size):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = hardcharger_employee.toArrow(batch_size=batch_size)
        if batch_size:
            result.read_all()

    assert not any("extra copy of the rows" in str(warning.message) for warning in caught)


def test_to_arrow_batch(hardcharger_employee: DuckDBDataFrame):
    record_batch_reader = hardcharger_employee.toArrow(batch_size=1)
    first_batch = record_batch_reader.read_next_batch()
    assert first_batch.num_rows == 1
    assert first_batch.num_columns == 5
    assert first_batch.column_names == [
        "employee_id",
        "fname",
        "lname",
        "age",
        "store_id",
    ]
    assert first_batch.column(0).to_pylist() == [1]
    assert first_batch.column(1).to_pylist() == ["Jack"]
    assert first_batch.column(2).to_pylist() == ["Shephard"]
    assert first_batch.column(3).to_pylist() == [37]
    assert first_batch.column(4).to_pylist() == [1]
    second_batch = record_batch_reader.read_next_batch()
    assert second_batch.num_rows == 1
    assert second_batch.num_columns == 5
    assert second_batch.column(0).to_pylist() == [2]
    assert second_batch.column(1).to_pylist() == ["John"]
    assert second_batch.column(2).to_pylist() == ["Locke"]
    assert second_batch.column(3).to_pylist() == [65]
    assert second_batch.column(4).to_pylist() == [1]
    third_batch = record_batch_reader.read_next_batch()
    assert third_batch.num_rows == 1
    assert third_batch.num_columns == 5
    assert third_batch.column(0).to_pylist() == [3]
    assert third_batch.column(1).to_pylist() == ["Kate"]
    assert third_batch.column(2).to_pylist() == ["Austen"]
    assert third_batch.column(3).to_pylist() == [37]
    assert third_batch.column(4).to_pylist() == [2]
    fourth_batch = record_batch_reader.read_next_batch()
    assert fourth_batch.num_rows == 1
    assert fourth_batch.num_columns == 5
    assert fourth_batch.column(0).to_pylist() == [4]
    assert fourth_batch.column(1).to_pylist() == ["Claire"]
    assert fourth_batch.column(2).to_pylist() == ["Littleton"]
    assert fourth_batch.column(3).to_pylist() == [27]
    assert fourth_batch.column(4).to_pylist() == [2]
    fifth_batch = record_batch_reader.read_next_batch()
    assert fifth_batch.num_rows == 1
    assert fifth_batch.num_columns == 5
    assert fifth_batch.column(0).to_pylist() == [5]
    assert fifth_batch.column(1).to_pylist() == ["Hugo"]
    assert fifth_batch.column(2).to_pylist() == ["Reyes"]
    assert fifth_batch.column(3).to_pylist() == [29]
    assert fifth_batch.column(4).to_pylist() == [100]
    with pytest.raises(StopIteration):
        record_batch_reader.read_next_batch()


def test_to_arrow_after_other_collection_methods(hardcharger_session: DuckDBSession):
    df = hardcharger_session.createDataFrame([(1, [1, 2, 3]), (2, [4, 5])], ["id", "values"])

    assert len(df.collect()) == 2
    assert len(df.toPandas()) == 2
    assert df.toArrow().column("id").to_pylist() == [1, 2]
    assert [batch.column("id").to_pylist() for batch in df.toArrow(batch_size=1)] == [[1], [2]]


def test_lambda_functions_with_collection_and_pandas(hardcharger_session: DuckDBSession):
    df = hardcharger_session.createDataFrame([(1, [1, 2, 3]), (2, [4, 5])], ["id", "values"])
    transformed = df.select(F.transform("values", lambda x: x * 2).alias("doubled"))
    filtered = df.select(F.filter("values", lambda x: x > 1).alias("filtered"))

    assert transformed.collect() == [types.Row(doubled=[2, 4, 6]), types.Row(doubled=[8, 10])]
    assert filtered.collect() == [types.Row(filtered=[2, 3]), types.Row(filtered=[4, 5])]
    assert transformed.toPandas()["doubled"].tolist() == [[2, 4, 6], [8, 10]]
    assert filtered.toPandas()["filtered"].tolist() == [[2, 3], [4, 5]]


def test_explain(hardcharger_employee: DuckDBDataFrame, capsys):
    hardcharger_employee.explain()
    plan = capsys.readouterr().out.lower()
    assert "column data scan" in plan.replace("_", " ")
    assert "~5 rows" in plan


def test_duplicate_cte(hardcharger_session: DuckDBSession):
    con = hardcharger_session._conn

    con.execute("CREATE VIEW foo AS SELECT 'a' as key, 1 as idx")
    con.execute("CREATE VIEW bar AS SELECT 'b' as key, 2 as smth")

    foo = hardcharger_session.table("foo").filter(F.col("idx") == 1)
    bar = hardcharger_session.table("bar").filter(F.col("smth") == 2)

    df = foo.join(bar, "key", "left")

    df = df.unionByName(df)

    results = hardcharger_session._collect(expressions=df._get_expressions(optimize=True))
    assert results == [
        types.Row(key="a", idx=1, smth=None),
        types.Row(key="a", idx=1, smth=None),
    ]


# https://github.com/eakmanrq/sqlframe/issues/711
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("join_on_expression", [False, True])
def test_select_columns_from_joined_aggregations(
    hardcharger_session: DuckDBSession, reverse: bool, join_on_expression: bool
):
    df = hardcharger_session.createDataFrame(
        [("US", 18.0), ("US", 15.0), ("Japan", 24.0)], ["Origin", "MPG"]
    )
    averages = df.groupBy("Origin").agg(F.avg("MPG").alias("Avg MPG"))
    counts = df.groupBy("Origin").agg(F.count("*").alias("Count"))
    left, right = (counts, averages) if reverse else (averages, counts)
    on = left["Origin"] == right["Origin"] if join_on_expression else "Origin"

    result = (
        left.join(right, on=on, how="inner")
        .select(counts["Origin"], counts["Count"], averages["Avg MPG"])
        .orderBy("Origin")
    )

    assert result.columns == ["Origin", "Count", "Avg MPG"]
    assert result.collect() == [
        types.Row(Origin="Japan", Count=1, **{"Avg MPG": 24.0}),
        types.Row(Origin="US", Count=2, **{"Avg MPG": 16.5}),
    ]


@pytest.mark.parametrize("projection", ["*", "source.*"])
def test_select_left_column_after_join_with_wildcard_projection(
    hardcharger_session: DuckDBSession, projection: str
):
    hardcharger_session._conn.execute("CREATE TABLE wildcard_source AS SELECT 1 AS id, 10 AS value")
    left = hardcharger_session.sql(f"SELECT {projection} FROM wildcard_source AS source", qualify=False)
    right = left.select("id", (F.col("value") + 100).alias("value"))

    result = left.join(right, left["id"] == right["id"]).select(left["value"])

    assert result.collect() == [types.Row(value=10)]


# https://github.com/eakmanrq/sqlframe/issues/512
def test_select_star_join_with_external_tables(hardcharger_session: DuckDBSession):
    con = hardcharger_session._conn

    con.execute("CREATE TABLE t1 AS SELECT 1 AS id, 'a' AS val")
    con.execute("CREATE TABLE t2 AS SELECT 1 AS id, 'b' AS other")

    left = hardcharger_session.sql("SELECT * FROM t1").filter(F.col("val") == "a").select("id", "val")
    right = hardcharger_session.sql("SELECT * FROM t2").select("id")

    result = left.join(right, "id", "leftanti")
    assert result.count() == 0


# https://github.com/eakmanrq/sqlframe/issues/553
def test_special_characters_in_column_names(hardcharger_session: DuckDBSession):
    con = hardcharger_session._conn
    con.execute(
        """CREATE VIEW special_cols AS SELECT 'a' AS "'ABC'", 'b' AS "Map_CD1_%", 'c' AS "\u2018ABC\u2019" """
    )

    df = hardcharger_session.table("special_cols")

    # Verify schema works without BinderException
    schema = df.schema
    assert len(schema.fields) == 3
    field_names = [f.name for f in schema.fields]
    assert field_names == ["`'ABC'`", "`Map_CD1_%`", "\u2018ABC\u2019"]

    # Verify collect works - Row keys preserve original case from cursor description
    result = df.collect()
    assert len(result) == 1
    assert result[0]["'ABC'"] == "a"
    assert result[0]["Map_CD1_%"] == "b"
    assert result[0]["\u2018ABC\u2019"] == "c"


# https://github.com/eakmanrq/sqlframe/issues/557
def test_dict_rows_missing_columns(hardcharger_session: DuckDBSession):
    df = hardcharger_session.createDataFrame(
        [{"name": "xxx"}, {"name": "yyy"}],
        schema={"_id": "varchar", "name": "varchar"},
    )
    result = df.collect()
    assert len(result) == 2
    assert result[0]["_id"] is None
    assert result[0]["name"] == "xxx"
    assert result[1]["_id"] is None
    assert result[1]["name"] == "yyy"


def test_schema_lookup_leaves_no_temp_view(hardcharger_employee: DuckDBDataFrame):
    session = hardcharger_employee.session

    def temp_view_count() -> int:
        return session._collect("SELECT COUNT(*) FROM duckdb_views() WHERE temporary")[0][0]

    before = temp_view_count()
    for _ in range(3):
        assert hardcharger_employee.schema is not None
    assert temp_view_count() == before
