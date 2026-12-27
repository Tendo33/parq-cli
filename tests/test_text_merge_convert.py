"""--all-text, name-based merge, and lossless CSV/XLSX conversion."""

import json
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

import parq.formats._chunk_writers as writers
from parq.cli import app
from parq.reader import MultiFormatReader, merge_files

runner = CliRunner()


def _run(*args):
    result = runner.invoke(app, [str(arg) for arg in args])
    assert result.exit_code == 0, result.output
    return result.stdout


def _write(path, **columns):
    pq.write_table(pa.table(columns), path)
    return path


@pytest.fixture
def late(tmp_path):
    """Numbers for well over the 1 MiB inference block, then text."""
    path = tmp_path / "late.csv"
    rows = "".join(f"{i:07d},{i}\n" for i in range(120_000))
    path.write_text(f"code,v\n{rows}0120000,N-A\n", encoding="utf-8")
    return path


def test_all_text_reads_a_column_that_changes_type(late, tmp_path):
    failed = runner.invoke(app, ["tail", str(late), "-o", "plain"])
    assert failed.exit_code == 1
    assert "--all-text" in failed.stderr
    assert _run("count", late, "-o", "plain") == "120001\n"
    assert _run("tail", "-n", "1", late, "--all-text", "-o", "plain") == "code\tv\n0120000\tN-A\n"
    assert _run("--all-text", "head", "-n", "1", late, "-o", "plain") == "code\tv\n0000000\t0\n"
    _run("convert", late, tmp_path / "out.parquet", "--all-text")
    assert pq.read_table(tmp_path / "out.parquet")["code"][-1].as_py() == "0120000"


def test_all_text_applies_to_every_csv_command(tmp_path):
    left, right = tmp_path / "l.csv", tmp_path / "r.csv"
    left.write_text("id,zip\n01,007\n02,008\n", encoding="utf-8")
    right.write_text("id,zip\n01,7\n02,008\n", encoding="utf-8")
    diff = ["diff", left, right, "--key", "id", "-o", "json"]
    assert json.loads(_run(*diff))["changed_count"] == 0
    changed = json.loads(_run(*diff, "--all-text"))
    assert changed["changed_rows"] == [{"key": "01", "left": {"zip": "007"}, "right": {"zip": "7"}}]
    _run("merge", left, right, tmp_path / "m.csv", "--all-text")
    assert '"007"' in (tmp_path / "m.csv").read_text(encoding="utf-8")
    _run("split", left, "-r", "1", "-n", tmp_path / "p%d.csv", "--all-text")
    assert '"02","008"' in (tmp_path / "p1.csv").read_text(encoding="utf-8")
    assert "string" in _run("schema", left, "--all-text", "-o", "plain")
    assert "string" in _run("stats", left, "--all-text", "-c", "zip", "-o", "plain")


def test_merge_widens_numbers_and_matches_columns_by_name(tmp_path):
    a = _write(tmp_path / "a.parquet", i=pa.array([1], pa.int32()), x=pa.array([1], pa.int64()))
    b = _write(tmp_path / "b.parquet", x=[2.5], i=pa.array([2**40], pa.int64()))
    out = tmp_path / "m.parquet"
    assert merge_files([a, b], out) == 2
    assert pq.read_table(out).to_pydict() == {"i": [1, 2**40], "x": [1.0, 2.5]}


def test_merge_refuses_a_lossy_widening(tmp_path):
    a = _write(tmp_path / "a.parquet", x=[2**53 + 1])
    b = _write(tmp_path / "b.parquet", x=[0.5])
    out = _write(tmp_path / "m.parquet", keep=[1])
    with pytest.raises(ValueError, match="does not fit"):
        merge_files([a, b], out, force=True)
    assert pq.read_table(out).to_pydict() == {"keep": [1]}


def test_merge_fills_missing_columns_only_on_request(tmp_path):
    a = tmp_path / "a.parquet"
    pq.write_table(pa.table([[1]], pa.schema([pa.field("id", pa.int64(), nullable=False)])), a)
    b = _write(tmp_path / "b.parquet", extra=["e"])
    out = tmp_path / "m.parquet"
    refused = runner.invoke(app, ["merge", str(a), str(b), str(out), "-o", "plain"])
    assert refused.exit_code == 1
    assert "--fill-missing" in refused.stderr
    _run("merge", a, b, out, "--fill-missing")
    assert pq.read_table(out).to_pydict() == {"id": [1, None], "extra": [None, "e"]}


def test_merge_accepts_identical_repeated_names(tmp_path):
    path = tmp_path / "d.parquet"
    pq.write_table(pa.Table.from_arrays([pa.array([1]), pa.array(["p"])], names=["d", "d"]), path)
    out = tmp_path / "m.parquet"
    assert merge_files([path, path], out) == 2
    with pq.ParquetFile(out) as merged:
        assert merged.read().column(1).to_pylist() == ["p", "p"]


def test_parquet_written_from_csv_is_compressed(tmp_path):
    source = tmp_path / "a.csv"
    source.write_text("a\n1\n2\n", encoding="utf-8")
    _run("convert", source, tmp_path / "a.parquet")
    _run("split", source, "-r", "1", "-n", tmp_path / "p%d.parquet")
    for name in ("a.parquet", "p0.parquet"):
        metadata = pq.read_metadata(tmp_path / name)
        assert metadata.row_group(0).column(0).compression == "SNAPPY"


def test_nested_columns_become_json_in_csv(tmp_path):
    source = _write(
        tmp_path / "n.parquet",
        id=[1, 2],
        tags=[["é", None], None],
        info=[{"k": float("nan"), "b": b"\xff"}, None],
    )
    _run("convert", source, tmp_path / "n.csv")
    rows = MultiFormatReader(str(tmp_path / "n.csv"), all_text=True).read_head().to_pylist()
    assert json.loads(rows[0]["tags"]) == ["é", None]
    assert json.loads(rows[0]["info"]) == {"k": None, "b": "/w=="}
    assert rows[1]["tags"] == ""


class TestXlsxKeepsValues:
    @pytest.fixture(autouse=True)
    def _needs_xlsx(self):
        pytest.importorskip("openpyxl")
        pytest.importorskip("python_calamine")

    def test_text_numbers_and_zones_survive(self, tmp_path):
        source = _write(
            tmp_path / "x.parquet",
            **{
                "=h": ["=1+1", "#N/A"],
                "order": [123456789012345678, 999999999999999],
                "at": [datetime(2024, 1, 1, 8, tzinfo=timezone.utc)] * 2,
                "tags": [[1, None], []],
            },
        )
        out = tmp_path / "x.xlsx"
        _run("convert", source, out)
        rows = json.loads(_run("head", out, "-o", "json"))["rows"]
        assert rows[0] == {
            "=h": "=1+1",
            "order": "123456789012345678",
            "at": "2024-01-01 08:00:00+00:00",
            "tags": "[1, null]",
        }
        assert rows[1]["=h"] == "#N/A"

    def test_excel_limits_are_errors(self, tmp_path, monkeypatch):
        long = _write(tmp_path / "long.parquet", s=["x" * 32_768])
        with pytest.raises(ValueError, match="32,767 characters"):
            MultiFormatReader(str(long)).convert_file(tmp_path / "long.xlsx")
        monkeypatch.setattr(writers, "_XLSX_MAX_ROWS", 3)
        rows = _write(tmp_path / "rows.parquet", s=[1, 2, 3])
        with pytest.raises(ValueError, match="data rows"):
            MultiFormatReader(str(rows)).convert_file(tmp_path / "rows.xlsx")
        assert not list(tmp_path.glob("*.xlsx"))
