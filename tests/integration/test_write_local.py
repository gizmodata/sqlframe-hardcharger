"""Writing files on the client (.option("clientSideWrite", True)), and saveAsTable() with a path."""

import json
import os
import re

import pyarrow.parquet as pa_parquet
import pytest

from sqlframe_hardcharger import functions as F


def _part_files(folder):
    return sorted(name for name in os.listdir(folder) if name.startswith("part-"))


def _read_back(folder):
    return pa_parquet.read_table(source=str(folder)).sort_by("n").to_pylist()


@pytest.fixture
def numbers(session):
    return session.createDataFrame(data=[(n, f"v{n}") for n in range(10)], schema=["n", "s"])


class TestClientSideParquetWrite:
    def test_writes_a_spark_style_folder_on_the_client(self, session, numbers, tmp_path):
        out = tmp_path / "out"

        numbers.write.option("clientSideWrite", True).parquet(str(out))

        parts = _part_files(folder=out)
        assert len(parts) == 1
        assert parts[0].startswith("part-00000-") and parts[0].endswith("-c000.snappy.parquet")
        assert (out / "_SUCCESS").exists()
        assert _read_back(folder=out) == [{"n": n, "s": f"v{n}"} for n in range(10)]
        assert [name for name in os.listdir(tmp_path) if name != "out"] == []  # no staging left behind

    def test_nested_and_map_columns_round_trip(self, session, tmp_path):
        source = tmp_path / "forms.jsonl"
        with open(source, "w") as f:
            for n in range(20):  # keys each in 1 of 20 objects: below DuckDB's 10% appearance rule
                attribute = {f"form{n}_{i}": {"name": f"a{i}", "value": str(i)} for i in range(250)}
                f.write(json.dumps(obj={"n": n, "meta": {"_oid": f"id{n}"}, "attribute": attribute}) + "\n")
        df = session.read.json(str(source))
        out = tmp_path / "out"

        df.write.option("clientSideWrite", True).parquet(str(out))

        table = pa_parquet.read_table(source=str(out))
        assert str(table.schema.field("attribute").type).startswith("map<string, struct<name: string, value: string>")
        rows = table.sort_by("n").to_pylist()
        assert rows[1]["meta"] == {"_oid": "id1"}
        assert len(rows[1]["attribute"]) == 250
        assert dict(rows[1]["attribute"])["form1_7"] == {"name": "a7", "value": "7"}

    def test_max_records_per_file_rolls_files(self, session, numbers, tmp_path):
        out = tmp_path / "out"

        numbers.write.option("clientSideWrite", True).option("maxRecordsPerFile", 3).parquet(str(out))

        parts = _part_files(folder=out)
        # As Spark names them: one task (part-00000), the file counter cNNN rolling.
        assert [re.sub(r"-[0-9a-f-]{36}-", "-<id>-", part) for part in parts] == [
            f"part-00000-<id>-c{counter:03d}.snappy.parquet" for counter in range(4)
        ]
        assert [pa_parquet.read_metadata(where=str(out / part)).num_rows for part in parts] == [3, 3, 3, 1]
        assert _read_back(folder=out) == [{"n": n, "s": f"v{n}"} for n in range(10)]

    def test_compression(self, session, numbers, tmp_path):
        numbers.write.option("clientSideWrite", True).option("compression", "none").parquet(str(tmp_path / "plain"))
        numbers.write.option("clientSideWrite", True).option("compression", "zstd").parquet(str(tmp_path / "zstd"))

        assert _part_files(folder=tmp_path / "plain")[0].endswith("-c000.parquet")
        zstd_part = tmp_path / "zstd" / _part_files(folder=tmp_path / "zstd")[0]
        assert zstd_part.name.endswith("-c000.zstd.parquet")
        assert pa_parquet.read_metadata(where=str(zstd_part)).row_group(0).column(0).compression == "ZSTD"
        with pytest.raises(ValueError, match="Unsupported parquet compression 'lzma'"):
            numbers.write.option("clientSideWrite", True).option("compression", "lzma").parquet(str(tmp_path / "x"))

    def test_modes(self, session, numbers, tmp_path):
        out = tmp_path / "out"
        writer = numbers.write.option("clientSideWrite", True)
        writer.parquet(str(out))

        with pytest.raises(FileExistsError, match="Path already exists"):
            writer.parquet(str(out))
        numbers.limit(2).write.option("clientSideWrite", True).mode("ignore").parquet(str(out))
        assert len(_read_back(folder=out)) == 10

        numbers.limit(2).write.option("clientSideWrite", True).mode("overwrite").parquet(str(out))
        assert _read_back(folder=out) == [{"n": 0, "s": "v0"}, {"n": 1, "s": "v1"}]

        numbers.limit(2).write.option("clientSideWrite", True).mode("append").parquet(str(out))
        assert len(_part_files(folder=out)) == 2
        assert [row["n"] for row in _read_back(folder=out)] == [0, 0, 1, 1]

    def test_overwrite_refuses_a_folder_holding_other_files(self, session, numbers, tmp_path):
        out = tmp_path / "mine"
        out.mkdir()
        (out / "notes.txt").write_text(data="keep me")

        with pytest.raises(FileExistsError, match=r"Refusing to overwrite .*notes\.txt"):
            numbers.write.option("clientSideWrite", True).mode("overwrite").parquet(str(out))

        assert os.listdir(out) == ["notes.txt"]

    def test_a_failed_write_leaves_the_old_files(self, session, numbers, tmp_path):
        out = tmp_path / "out"
        numbers.write.option("clientSideWrite", True).parquet(str(out))
        before = sorted(os.listdir(out))
        session._cur.execute("CREATE OR REPLACE TEMP TABLE write_fails AS SELECT range AS r FROM range(300000)")
        failing = session.table("write_fails").select(
            F.expr("CASE WHEN r > 150000 THEN error('boom') ELSE r END").alias("n")
        )

        with pytest.raises(Exception, match="boom"):
            failing.write.option("clientSideWrite", True).mode("overwrite").parquet(str(out))

        assert sorted(os.listdir(out)) == before
        assert len(_read_back(folder=out)) == 10
        assert sorted(os.listdir(tmp_path)) == ["out"]

    def test_empty_result_writes_one_file_with_the_schema(self, session, numbers, tmp_path):
        out = tmp_path / "out"

        numbers.where(F.col("n") > 100).write.option("clientSideWrite", True).parquet(str(out))

        parts = _part_files(folder=out)
        assert len(parts) == 1
        table = pa_parquet.read_table(source=str(out / parts[0]))
        assert table.num_rows == 0
        assert table.schema.names == ["n", "s"]

    def test_refuses_what_it_cannot_write(self, session, numbers, tmp_path):
        with pytest.raises(ValueError, match="is a URL"):
            numbers.write.option("clientSideWrite", True).parquet("s3://bucket/out")
        with pytest.raises(ValueError, match="parquet only, not 'csv'"):
            numbers.write.option("clientSideWrite", True).csv(str(tmp_path / "out"))
        with pytest.raises(NotImplementedError, match="partitionBy"):
            numbers.write.option("clientSideWrite", True).parquet(str(tmp_path / "out"), partitionBy="n")


class TestSaveAsTableWithPath:
    """df.write.format("parquet").option("path", p).saveAsTable(t), as IQVIA's notebook writes it:
    SQLFrame saved the table and silently wrote no files."""

    def test_client_side_table_and_files(self, session, numbers, tmp_path):
        out = tmp_path / "patient_forms_parquet"

        (
            numbers.write.format("parquet")
            .option("path", str(out))
            .option("clientSideWrite", True)
            .mode("overwrite")
            .saveAsTable("save_as_table_client")
        )

        assert session.table("save_as_table_client").count() == 10
        assert _read_back(folder=out) == [{"n": n, "s": f"v{n}"} for n in range(10)]

    def test_server_side_files_without_the_option(self, session, numbers, tmp_path):
        # The test server runs on this machine, so the file the server writes is visible here.
        out = tmp_path / "server_side.parquet"

        numbers.write.format("parquet").option("path", str(out)).mode("overwrite").saveAsTable("save_as_table_server")

        assert session.table("save_as_table_server").count() == 10
        assert out.is_file()
        assert pa_parquet.read_table(source=str(out)).num_rows == 10

    def test_without_a_path_only_the_table(self, session, numbers, tmp_path):
        numbers.write.format("parquet").mode("overwrite").saveAsTable("save_as_table_only")

        assert session.table("save_as_table_only").count() == 10
        assert os.listdir(tmp_path) == []


def _count_page_fetches(session, monkeypatch):
    """Record the rows of every page the client-side writer fetches."""
    fetched = []
    cursor_class = type(session._conn.cursor())
    fetch = cursor_class.fetch_arrow_table

    def counting_fetch(cursor):
        table = fetch(cursor)
        if table.num_rows:
            fetched.append((table.num_rows, table.nbytes))
        return table

    monkeypatch.setattr(target=cursor_class, name="fetch_arrow_table", value=counting_fetch)
    return fetched


def test_client_side_write_fetches_in_pages_and_keeps_order(session, tmp_path, monkeypatch):
    """The server sends results in batches of up to 122,880 rows whatever their size; the writer
    fetches rowid ranges of about _CLIENT_WRITE_PAGE_BYTES instead, so wide rows stay bounded."""
    from sqlframe_hardcharger import readwriter

    monkeypatch.setattr(target=readwriter, name="_CLIENT_WRITE_PAGE_BYTES", value=4096)
    fetched = _count_page_fetches(session=session, monkeypatch=monkeypatch)
    df = session.createDataFrame(data=[(n, "x" * 50) for n in range(500)], schema=["n", "pad"])
    out = tmp_path / "out"

    df.orderBy(F.col("n").desc()).write.option("clientSideWrite", True).parquet(str(out))

    assert len(fetched) > 5
    assert sum(rows for rows, _ in fetched) == 500
    written = pa_parquet.read_table(source=str(out)).column("n").to_pylist()
    assert written == list(range(499, -1, -1))  # every row, in the DataFrame's order


def test_pages_stay_bounded_when_rows_grow(session, tmp_path, monkeypatch):
    """Small rows first, then 10 KB rows: page sizes come from the server's running total of
    each row's size, not from the previous page, so no page holds far more than the budget."""
    from sqlframe_hardcharger import readwriter

    budget = 256 * 1024
    monkeypatch.setattr(target=readwriter, name="_CLIENT_WRITE_PAGE_BYTES", value=budget)
    fetched = _count_page_fetches(session=session, monkeypatch=monkeypatch)
    session._cur.execute(
        "CREATE OR REPLACE TEMP TABLE growing AS SELECT r AS n, CASE WHEN r < 5000 THEN 'x' ELSE repeat('y', 10000) END AS pad "
        "FROM range(5200) AS t(r) ORDER BY r"
    )
    out = tmp_path / "out"

    session.table("growing").orderBy("n").write.option("clientSideWrite", True).parquet(str(out))

    assert sum(rows for rows, _ in fetched) == 5200
    assert max(nbytes for _, nbytes in fetched) < 3 * budget
    assert pa_parquet.read_table(source=str(out)).column("n").to_pylist() == list(range(5200))
