"""What a write may delete or change, and what a failed write leaves behind (client-side Parquet,
saveAsTable() with a path, the server-side COPY)."""

import os
import re
import uuid

import pyarrow.parquet as pa_parquet
import pytest

from sqlframe_hardcharger import functions as F
from sqlframe_hardcharger import readwriter


def _tree(folder):
    """Every path under ``folder``, relative, folders marked with a trailing slash."""
    found = []
    for root, dirs, files in os.walk(folder):
        rel = os.path.relpath(root, folder)
        for name in dirs:
            found.append(os.path.normpath(os.path.join(rel, name)) + "/")
        for name in files:
            found.append(os.path.normpath(os.path.join(rel, name)))
    return sorted(re.sub(r"[0-9a-f]{8}-[0-9a-f-]{27}", "<id>", entry) for entry in found)


def _rows(folder):
    return pa_parquet.read_table(source=str(folder)).num_rows


@pytest.fixture
def numbers(session):
    return session.createDataFrame(data=[(n, f"v{n}") for n in range(10)], schema=["n", "s"])


@pytest.fixture
def three(session):
    return session.createDataFrame(data=[(n, f"w{n}") for n in range(3)], schema=["n", "s"])


def _client(df):
    return df.write.option("clientSideWrite", True)


class TestOverwriteDeletesOnlyItsOwnFiles:
    def test_sub_folders_named_like_part_files_are_kept(self, three, tmp_path):
        out = tmp_path / "out"
        (out / "part-time-contracts" / "2026").mkdir(parents=True)
        (out / "part-time-contracts" / "2026" / "important.docx").write_text(data="keep")
        (out / "_started_project_notes").mkdir()
        before = _tree(folder=tmp_path)

        with pytest.raises(FileExistsError, match=r"Refusing to overwrite .*part-time-contracts/"):
            _client(df=three).mode("overwrite").parquet(str(out))

        assert _tree(folder=tmp_path) == before

    def test_a_part_named_file_that_is_not_parquet_is_kept(self, three, tmp_path):
        out = tmp_path / "out"
        out.mkdir()
        (out / "part-2-of-my-novel.txt").write_text(data="keep")

        with pytest.raises(FileExistsError, match="part-2-of-my-novel.txt"):
            _client(df=three).mode("overwrite").parquet(str(out))

        assert (out / "part-2-of-my-novel.txt").read_text() == "keep"

    def test_a_symlinked_target_is_refused_not_replaced(self, numbers, three, tmp_path):
        real = tmp_path / "bigdisk" / "out"
        real.parent.mkdir()
        _client(df=numbers).parquet(str(real))
        link = tmp_path / "out"
        link.symlink_to(real)

        with pytest.raises(FileExistsError, match="symbolic link"):
            _client(df=three).mode("overwrite").parquet(str(link))

        assert link.is_symlink() and _rows(folder=real) == 10

    def test_a_regular_file_at_the_path_is_kept(self, three, tmp_path):
        thesis = tmp_path / "thesis.docx"
        thesis.write_text(data="keep")

        for mode in ("overwrite", "append", "error"):
            with pytest.raises(FileExistsError, match="is a file"):
                _client(df=three).mode(mode).parquet(str(thesis))

        assert thesis.read_text() == "keep"

    def test_harmless_os_files_do_not_block_overwriting_own_output(self, numbers, three, tmp_path):
        out = tmp_path / "out"
        _client(df=numbers).parquet(str(out))
        (out / ".DS_Store").write_text(data="finder")
        (out / "_metadata").write_text(data="spark summary")

        _client(df=three).mode("overwrite").parquet(str(out))

        assert _rows(folder=out) == 3


class TestPaths:
    def test_tilde_is_the_home_folder(self, three, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        (tmp_path / "home").mkdir()
        monkeypatch.chdir(tmp_path)

        _client(df=three).parquet("~/out")

        assert _rows(folder=tmp_path / "home" / "out") == 3
        assert not (tmp_path / "~").exists()

    def test_file_url_is_a_local_path(self, three, tmp_path):
        _client(df=three).parquet(f"file://{tmp_path}/out")

        assert _rows(folder=tmp_path / "out") == 3

    @pytest.mark.parametrize("path", ["dbfs:/mnt/out", "s3://bucket/out", "abfss://c@a.dfs.core.windows.net/x"])
    def test_other_urls_are_refused(self, three, path, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)

        with pytest.raises(ValueError, match="is a URL"):
            _client(df=three).parquet(path)

        assert os.listdir(tmp_path) == []

    def test_empty_path_is_refused(self, three):
        with pytest.raises(ValueError, match="needs a path"):
            _client(df=three).mode("overwrite").parquet("")

    def test_parent_folders_made_for_a_failed_write_are_removed(self, session, tmp_path):
        session._cur.execute("CREATE OR REPLACE TEMP TABLE fails_later AS SELECT range AS r FROM range(1000)")
        failing = session.table("fails_later").select(
            F.expr("CASE WHEN r > 500 THEN error('boom') ELSE r END").alias("n")
        )

        with pytest.raises(Exception, match="boom"):
            _client(df=failing).parquet(str(tmp_path / "a" / "b" / "c" / "out"))

        assert os.listdir(tmp_path) == []


class TestFailedWritesChangeNothing:
    def test_overwrite_puts_the_old_folder_back_when_the_swap_fails(self, numbers, three, tmp_path, monkeypatch):
        out = tmp_path / "out"
        _client(df=numbers).parquet(str(out))
        before = _tree(folder=tmp_path)
        rename = os.rename

        def failing_rename(src, dst):
            if ".sqlframe-hardcharger-" in os.path.basename(src) and "-old-" not in os.path.basename(src):
                raise OSError(5, "Input/output error (injected)")
            return rename(src, dst)

        monkeypatch.setattr(target=readwriter.os, name="rename", value=failing_rename)
        with pytest.raises(OSError, match="injected"):
            _client(df=three).mode("overwrite").parquet(str(out))

        assert _tree(folder=tmp_path) == before
        assert _rows(folder=out) == 10

    def test_ctrl_c_during_the_swap_puts_the_old_folder_back(self, numbers, three, tmp_path, monkeypatch):
        out = tmp_path / "out"
        _client(df=numbers).parquet(str(out))
        before = _tree(folder=tmp_path)
        rename = os.rename
        calls = []

        def interrupted_rename(src, dst):
            calls.append(src)
            if len(calls) == 2:  # after the old folder was set aside, before the new one moved in
                raise KeyboardInterrupt
            return rename(src, dst)

        monkeypatch.setattr(target=readwriter.os, name="rename", value=interrupted_rename)
        with pytest.raises(KeyboardInterrupt):
            _client(df=three).mode("overwrite").parquet(str(out))

        assert _tree(folder=tmp_path) == before

    def test_append_moves_all_files_in_or_none(self, numbers, tmp_path, monkeypatch):
        out = tmp_path / "out"
        _client(df=numbers).parquet(str(out))
        before = _tree(folder=tmp_path)
        replace = os.replace
        calls = []

        def failing_replace(src, dst):
            calls.append(src)
            if len(calls) == 2:
                raise OSError(28, "No space left on device (injected)")
            return replace(src, dst)

        monkeypatch.setattr(target=readwriter.os, name="replace", value=failing_replace)
        with pytest.raises(OSError, match="injected"):
            _client(df=numbers).option("maxRecordsPerFile", 4).mode("append").parquet(str(out))

        assert _tree(folder=tmp_path) == before
        assert _rows(folder=out) == 10

    def test_a_failed_cleanup_does_not_undo_a_finished_write(self, numbers, tmp_path, monkeypatch, session):
        cursor_class = type(session._conn.cursor())
        execute = cursor_class.execute

        def failing_drop(cursor, operation, *args, **kwargs):
            if str(operation).startswith("DROP TABLE IF EXISTS sqlframe_hardcharger_write_"):
                raise ConnectionError("token expired before DROP (injected)")
            return execute(cursor, operation, *args, **kwargs)

        monkeypatch.setattr(target=cursor_class, name="execute", value=failing_drop)
        _client(df=numbers).parquet(str(tmp_path / "out"))

        assert _rows(folder=tmp_path / "out") == 10


class TestRowidColumn:
    def test_a_column_named_rowid_keeps_its_values_and_the_order(self, session, tmp_path):
        df = session.createDataFrame(data=[(9 - n, f"x{n}") for n in range(10)], schema=["RowId", "s"])
        out = tmp_path / "out"

        _client(df=df.orderBy("s")).parquet(str(out))

        table = pa_parquet.read_table(source=str(out))
        assert table.column_names == ["RowId", "s"]
        assert table.column("s").to_pylist() == [f"x{n}" for n in range(10)]
        assert table.column("RowId").to_pylist() == [9 - n for n in range(10)]


class TestSaveAsTableChecksFirst:
    def _table_rows(self, session, name):
        session._cur.execute(f"SELECT count(*) FROM {name}")
        return session._cur.fetchall()[0][0]

    def _missing(self, session, name):
        return not session.catalog.tableExists(name)

    def test_a_refused_file_write_leaves_no_table(self, session, numbers, tmp_path):
        name = f"sat_{uuid.uuid4().hex[:8]}"
        with pytest.raises(ValueError, match="parquet only"):
            numbers.write.format("csv").option("path", str(tmp_path / "x")).option("clientSideWrite", True).saveAsTable(
                name
            )
        assert self._missing(session=session, name=name)

        (tmp_path / "exists").mkdir()
        with pytest.raises(FileExistsError, match="Path already exists"):
            numbers.write.format("parquet").option("path", str(tmp_path / "exists")).option(
                "clientSideWrite", True
            ).saveAsTable(name)
        assert self._missing(session=session, name=name)

    def test_server_side_append_is_refused_before_the_table_changes(self, session, numbers, tmp_path):
        name = f"sat_{uuid.uuid4().hex[:8]}"
        numbers.write.saveAsTable(name)

        with pytest.raises(NotImplementedError, match="Append"):
            numbers.write.format("parquet").option("path", str(tmp_path / "f.parquet")).mode("append").saveAsTable(name)

        assert self._table_rows(session=session, name=name) == 10

    def test_ignore_with_an_existing_table_writes_nothing(self, session, numbers, three, tmp_path):
        name = f"sat_{uuid.uuid4().hex[:8]}"
        three.write.saveAsTable(name)
        out = tmp_path / "out"

        numbers.write.format("parquet").option("path", str(out)).option("clientSideWrite", True).mode(
            "ignore"
        ).saveAsTable(name)

        assert self._table_rows(session=session, name=name) == 3
        assert not out.exists()

    def test_the_table_and_the_files_hold_the_same_rows(self, session, tmp_path):
        name = f"sat_{uuid.uuid4().hex[:8]}"
        df = session.createDataFrame(data=[(n,) for n in range(20)], schema=["n"]).withColumn("r", F.rand())
        out = tmp_path / "out"

        df.write.format("parquet").option("path", str(out)).option("clientSideWrite", True).saveAsTable(name)

        session._cur.execute(f"SELECT n, r FROM {name} ORDER BY n")
        in_table = [tuple(row) for row in session._cur.fetchall()]
        in_files = sorted(zip(*[pa_parquet.read_table(source=str(out)).column(c).to_pylist() for c in ("n", "r")]))
        assert in_table == in_files


class TestServerSidePathQuoting:
    def test_a_quote_in_the_path_is_a_quote(self, numbers, tmp_path):
        out = tmp_path / "o'brien.parquet"

        numbers.write.mode("overwrite").parquet(str(out))

        assert _rows(folder=out) == 10

    def test_a_path_cannot_add_statements(self, session, numbers, tmp_path):
        marker = f"injected_{uuid.uuid4().hex[:8]}"
        out = f"{tmp_path}/x.parquet' (FORMAT parquet); CREATE TABLE {marker} AS SELECT 1 AS pwned; --"

        numbers.write.mode("overwrite").parquet(out)

        assert not session.catalog.tableExists(marker)
        assert _rows(folder=out) == 10


class TestSmallerThings:
    def test_spark_file_names_for_each_codec(self, three, tmp_path):
        for codec, extension in (("gzip", ".gz.parquet"), ("brotli", ".br.parquet"), ("none", "-c000.parquet")):
            out = tmp_path / codec
            _client(df=three).option("compression", codec).parquet(str(out))
            (part,) = [name for name in os.listdir(out) if name.startswith("part-")]
            assert part.endswith(extension), part

    def test_mode_default_is_error(self, three, tmp_path):
        _client(df=three).mode("default").parquet(str(tmp_path / "out"))
        with pytest.raises(FileExistsError):
            _client(df=three).mode("default").parquet(str(tmp_path / "out"))

    @pytest.mark.parametrize("value", [-1, "abc"])
    def test_bad_max_records_is_refused_before_any_work(self, three, tmp_path, value):
        with pytest.raises(ValueError, match="maxRecordsPerFile"):
            _client(df=three).option("maxRecordsPerFile", value).parquet(str(tmp_path / "out"))
        assert os.listdir(tmp_path) == []


class TestSecondReview:
    def test_server_side_save_as_table_respects_an_existing_path(self, session, numbers, three, tmp_path):
        out = tmp_path / "server.parquet"
        first = f"sat_{uuid.uuid4().hex[:8]}"
        numbers.write.format("parquet").option("path", str(out)).saveAsTable(first)

        second = f"sat_{uuid.uuid4().hex[:8]}"
        with pytest.raises(FileExistsError, match="Path already exists"):
            three.write.format("parquet").option("path", str(out)).saveAsTable(second)
        assert not session.catalog.tableExists(second)
        assert _rows(folder=out) == 10

        third = f"sat_{uuid.uuid4().hex[:8]}"
        three.write.format("parquet").option("path", str(out)).mode("ignore").saveAsTable(third)
        assert _rows(folder=out) == 10  # the file is kept; the new table is made

    def test_a_failing_file_write_leaves_the_table_as_it_was(self, session, tmp_path):
        name = f"sat_{uuid.uuid4().hex[:8]}"
        session._cur.execute(f"CREATE TABLE {name} AS SELECT range AS n, INTERVAL 1 DAY AS i FROM range(10)")
        df = session.table(name)
        writer = df.write.format("parquet").option("path", str(tmp_path / "out")).option("clientSideWrite", True)

        for _ in range(2):
            with pytest.raises(Exception, match="(?i)interval"):
                writer.mode("append").saveAsTable(name)
            session._cur.execute(f"SELECT count(*) FROM {name}")
            assert session._cur.fetchall()[0][0] == 10
        assert not (tmp_path / "out").exists()

    def test_another_writers_result_is_left_alone(self, numbers, three, tmp_path, monkeypatch):
        out = tmp_path / "out"
        _client(df=numbers).parquet(str(out))
        rename = os.rename

        def racing_rename(src, dst):
            result = rename(src, dst)
            if "-old-" in os.path.basename(dst):  # our old folder was just set aside
                os.makedirs(out)
                (out / "_SUCCESS").write_text(data="the other writer")
            return result

        monkeypatch.setattr(target=readwriter.os, name="rename", value=racing_rename)
        with pytest.raises(FileExistsError, match="previous data is at .*sqlframe-hardcharger-old-"):
            _client(df=three).mode("overwrite").parquet(str(out))

        assert (out / "_SUCCESS").read_text() == "the other writer"
        (old,) = [name for name in os.listdir(tmp_path) if "-old-" in name]
        assert _rows(folder=tmp_path / old) == 10

    def test_a_failed_restore_says_where_the_old_data_is(self, numbers, three, tmp_path, monkeypatch):
        out = tmp_path / "out"
        _client(df=numbers).parquet(str(out))
        rename = os.rename

        def failing_rename(src, dst):
            if "-old-" in os.path.basename(src) or (
                ".sqlframe-hardcharger-" in os.path.basename(src) and "-old-" not in os.path.basename(src)
            ):
                raise OSError(5, "Input/output error (injected)")
            return rename(src, dst)

        monkeypatch.setattr(target=readwriter.os, name="rename", value=failing_rename)
        with pytest.raises(OSError, match="it is at .*sqlframe-hardcharger-old-"):
            _client(df=three).mode("overwrite").parquet(str(out))

    def test_a_stale_staging_folder_does_not_block_overwrite(self, numbers, three, tmp_path):
        out = tmp_path / "out"
        _client(df=numbers).parquet(str(out))
        stale = out / ".sqlframe-hardcharger-staging-0123456789ab"
        stale.mkdir()
        os.utime(stale, (0, 0))  # a killed append's leftover, long ago

        _client(df=three).mode("overwrite").parquet(str(out))

        assert _rows(folder=out) == 3

    def test_a_live_appends_staging_folder_blocks_overwrite(self, numbers, three, tmp_path):
        out = tmp_path / "out"
        _client(df=numbers).parquet(str(out))
        (out / ".sqlframe-hardcharger-staging-0123456789ab").mkdir()  # just made: may be running

        with pytest.raises(FileExistsError, match="sqlframe-hardcharger-staging"):
            _client(df=three).mode("overwrite").parquet(str(out))

        assert _rows(folder=out) == 10

    def test_ignore_and_append_through_a_symlinked_folder(self, numbers, three, tmp_path):
        real = tmp_path / "real"
        _client(df=numbers).parquet(str(real))
        link = tmp_path / "link"
        link.symlink_to(real)

        _client(df=three).mode("ignore").parquet(str(link))
        assert _rows(folder=real) == 10
        _client(df=three).mode("append").parquet(str(link))
        assert link.is_symlink() and _rows(folder=real) == 13

    @pytest.mark.parametrize("form", ["file:{p}", "file://{p}", "file://localhost{p}"])
    def test_file_urls_are_local_paths(self, three, tmp_path, form):
        target = tmp_path / "my dir" / "out"
        target.parent.mkdir()
        _client(df=three).parquet(form.format(p=str(target).replace(" ", "%20")))
        assert _rows(folder=target) == 3

    def test_a_file_url_for_another_host_is_refused(self, three):
        with pytest.raises(ValueError, match="names host 'otherhost'"):
            _client(df=three).parquet("file://otherhost/tmp/out")

    def test_a_relative_path_with_a_colon_is_a_path(self, three, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        _client(df=three).parquet("run:1/out")
        assert _rows(folder=tmp_path / "run:1" / "out") == 3

    def test_save_as_table_keeps_a_rowid_column(self, session, tmp_path):
        name = f"sat_{uuid.uuid4().hex[:8]}"
        df = session.createDataFrame(data=[(9 - n, f"x{n}") for n in range(10)], schema=["rowid", "s"])

        df.write.format("parquet").option("path", str(tmp_path / "out")).option("clientSideWrite", True).saveAsTable(
            name
        )

        assert [field.name.lower() for field in session.table(name).schema.fields] == ["rowid", "s"]
        assert pa_parquet.read_table(source=str(tmp_path / "out")).column_names == ["rowid", "s"]


def test_server_side_partition_by(session, tmp_path):
    df = session.createDataFrame(data=[(n, n % 2) for n in range(6)], schema=["n", "half"])
    out = tmp_path / "parts"

    df.write.mode("overwrite").parquet(str(out), partitionBy="half")

    assert sorted(os.listdir(out)) == ["half=0", "half=1"]
    assert pa_parquet.read_table(source=str(out)).num_rows == 6
