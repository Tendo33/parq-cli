"""Values, names, and source files must survive a trip through the CLI."""

import json
import subprocess
import sys
from datetime import date, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from parq.cli import app
from parq.formats._common import _compute_stats_from_batches, _unique_names
from parq.reader import MultiFormatReader, merge_files

runner = CliRunner()


def _run(*args):
    result = runner.invoke(app, [str(arg) for arg in args])
    assert result.exit_code == 0, result.output
    return result.stdout


@pytest.fixture
def repeated(tmp_path):
    path = tmp_path / "dup.parquet"
    columns = [pa.array([1, 2]), pa.array(["p", "q"])]
    pq.write_table(pa.Table.from_arrays(columns, names=["d", "d"]), path)
    return path


def test_repeated_column_names_keep_their_values(repeated, tmp_path):
    assert _run("head", repeated, "-o", "plain") == "d\td\n1\tp\n2\tq\n"
    assert json.loads(_run("head", repeated, "-o", "json"))["rows"][0] == {"d": 1, "d_2": "p"}
    stats = json.loads(_run("stats", repeated, "-o", "json"))["columns"]
    assert [(row["name"], row["max"], row["cardinality"]) for row in stats] == [
        ("d", 2, None),
        ("d", None, 2),
    ]
    pytest.importorskip("openpyxl")
    pytest.importorskip("python_calamine")
    _run("convert", repeated, tmp_path / "dup.xlsx", "-o", "plain")
    assert "1\tp" in _run("head", tmp_path / "dup.xlsx", "-o", "plain")


def test_unique_names_do_not_take_a_real_column_name():
    assert _unique_names(["d", "d", "d_2"]) == ["d", "d_3", "d_2"]


def test_json_replaces_non_finite_numbers(tmp_path):
    path = tmp_path / "f.parquet"
    pq.write_table(pa.table({"f": [1.0, float("nan"), float("inf")], "l": [[float("nan")]] * 3}), path)

    def reject(token):
        pytest.fail(f"non-standard JSON literal {token}")

    rows = json.loads(_run("head", path, "-o", "json"), parse_constant=reject)["rows"]
    assert [row["f"] for row in rows] == [1.0, None, None]
    assert rows[0]["l"] == [None]
    json.loads(_run("stats", path, "-o", "json"), parse_constant=reject)


def test_rich_output_does_not_swallow_brackets(tmp_path):
    path = tmp_path / "m.parquet"
    pq.write_table(pa.table({"[red]c": ["[bold]q"], "ts": [datetime(2024, 1, 1)]}), path)
    schema = _run("schema", path)
    assert "[red]c" in schema
    assert "timestamp[us]" in schema
    assert "[red]c" in _run("head", path)


@pytest.mark.parametrize("shape", [["-f", "2"], ["-r", "2"]])
@pytest.mark.parametrize("suffix", ["parquet", "csv"])
def test_split_refuses_to_replace_its_source(tmp_path, shape, suffix):
    seed = tmp_path / "seed.parquet"
    pq.write_table(pa.table({"a": [1, 2, 3]}), seed)
    source = tmp_path / f"part-1.{suffix}"
    _run("convert", seed, source, "-o", "plain")
    before = source.read_bytes()
    pattern = tmp_path / f"part-%d.{suffix}"
    result = runner.invoke(
        app, ["split", str(source), *shape, "-n", str(pattern), "--force", "-o", "plain"]
    )
    assert result.exit_code == 1
    assert "must not be one of the inputs" in result.stderr
    assert source.read_bytes() == before
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(["seed.parquet", source.name])


def test_date_columns_have_range_and_cardinality(tmp_path):
    path = tmp_path / "t.parquet"
    days = [date(2024, 1, 3), None, date(2024, 1, 1), date(2024, 1, 3)]
    pq.write_table(pa.table({"day": days}), path, row_group_size=2)
    (row,) = MultiFormatReader(str(path)).get_stats()
    assert (row["min"], row["max"]) == (date(2024, 1, 1), date(2024, 1, 3))
    assert row["cardinality"] == 2
    assert row["top_values"][0] == {"value": "2024-01-03", "count": 2}


def test_time_zone_columns_keep_working_in_stats(tmp_path):
    path = tmp_path / "tz.parquet"
    zoned = pa.array([3_000_000, None, 1_000_000, 2_000_000], pa.timestamp("us", "UTC"))
    pq.write_table(pa.table({"t": zoned}), path)
    with pq.ParquetFile(path) as source:
        batches = list(source.iter_batches(batch_size=1))
    (row,) = _compute_stats_from_batches(batches, batches[0].schema)
    assert (row["min"].second, row["max"].second) == (1, 3)


def test_nested_nanoseconds_are_readable(tmp_path):
    path = tmp_path / "nested.parquet"
    ns, fine = pa.timestamp("ns"), 1700000000000000001
    table = pa.table(
        {
            "wait": pa.array([5], pa.duration("ns")),
            "events": pa.array([[{"at": fine}, None]], pa.list_(pa.struct([("at", ns)]))),
            "tags": pa.array([[("k", fine)]], pa.map_(pa.string(), ns)),
        }
    )
    pq.write_table(table, path)
    text = "2023-11-14 22:13:20.000000001"
    assert json.loads(_run("head", path, "-o", "json"))["rows"] == [
        {"wait": "5 ns", "events": [{"at": text}, None], "tags": [["k", text]]}
    ]


@pytest.mark.parametrize("arrow_limit", [2_000_000, -1])
@pytest.mark.parametrize("memory_limit", [100_000, 1])
def test_diff_reads_nanoseconds_on_every_path(tmp_path, monkeypatch, arrow_limit, memory_limit):
    import parq.reader as reader_mod

    monkeypatch.setattr(reader_mod, "DIFF_ARROW_ROW_LIMIT", arrow_limit)
    monkeypatch.setattr(reader_mod, "DIFF_MEMORY_ROW_LIMIT", memory_limit)
    left, right = tmp_path / "l.parquet", tmp_path / "r.parquet"
    base = 1700000000000000001
    for path, last in ((left, base), (right, base + 1)):
        times = pa.array([base, last], pa.timestamp("ns"))
        pq.write_table(pa.table({"id": [1, 2], "t": times}), path)
    result = reader_mod.diff_files(left, right, ["id"])
    assert [row["key"] for row in result["changed_rows"]] == [2]
    assert result["changed_rows"][0]["right"] == {"t": "2023-11-14 22:13:20.000000002"}


def test_dictionary_strings_are_counted(tmp_path):
    path = tmp_path / "d.parquet"
    pq.write_table(pa.table({"s": pa.array(["x", "y", "x"]).dictionary_encode()}), path)
    (row,) = MultiFormatReader(str(path)).get_stats()
    assert row["cardinality"] == 2
    assert row["top_values"][0] == {"value": "x", "count": 2}


def test_nanosecond_timestamps_are_readable(tmp_path):
    path = tmp_path / "ns.parquet"
    pq.write_table(pa.table({"t": pa.array([1700000000000000001], pa.timestamp("ns"))}), path)
    assert "2023-11-14 22:13:20.000000001" in _run("head", path, "-o", "plain")
    assert "22:13:20.000000001" in _run("stats", path, "-o", "plain")


def test_error_messages_name_the_problem(tmp_path):
    left, right = tmp_path / "l.parquet", tmp_path / "r.parquet"
    pq.write_table(pa.table({"a": [1]}), left)
    pq.write_table(pa.table({"a": [1], "extra": ["e"]}), right)
    for args in (["stats", left, "-c", "zzz"], ["convert", left, tmp_path / "o.csv", "-c", "zzz"]):
        result = runner.invoke(app, [str(arg) for arg in args] + ["-o", "plain"])
        assert "Columns not found in schema: ['zzz']" in result.stderr
    with pytest.raises(ValueError, match="record_count must be positive"):
        MultiFormatReader(str(left)).split_file(str(tmp_path / "p-%d.csv"), record_count=0)
    with pytest.raises(ValueError, match=r"l\.parquet has no column \['extra'\]"):
        merge_files([left, right], tmp_path / "m.parquet")


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX pipe semantics")
def test_closed_pipe_is_not_reported_as_a_read_failure(tmp_path):
    path = tmp_path / "big.parquet"
    pq.write_table(pa.table({"a": list(range(100_000))}), path)
    process = subprocess.Popen(
        [sys.executable, "-m", "parq", "head", "-n", "100000", str(path), "-o", "plain"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    process.stdout.readline()
    process.stdout.close()
    stderr = process.stderr.read()
    process.stderr.close()
    process.wait(timeout=30)
    assert stderr == b""
