"""Regressions an independent review found by comparing two versions."""

import itertools
import json
import os
import subprocess
import sys
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

import parq.reader as reader_mod
from parq.cli import app
from parq.reader import MultiFormatReader, diff_files, merge_files

runner = CliRunner()


def _write(path, **columns):
    pq.write_table(pa.table(columns), path)
    return path


@pytest.mark.parametrize("other", [pa.array([0.5]), pa.array([1]), pa.array(["x"])])
def test_merge_never_turns_decimals_into_another_type(tmp_path, other):
    money = pa.array([Decimal("12345678901234567.89")], pa.decimal128(20, 2))
    a, b = _write(tmp_path / "a.parquet", x=money), _write(tmp_path / "b.parquet", x=other)
    for pair in ([a, b], [b, a]):
        with pytest.raises(ValueError, match=r"(?s)x.*(decimal128\(20, 2\)|vs)"):
            merge_files(pair, tmp_path / "m.parquet")


def test_merge_does_not_turn_text_into_bytes(tmp_path):
    a, b = _write(tmp_path / "a.parquet", x=["t"]), _write(tmp_path / "b.parquet", x=[b"t"])
    with pytest.raises(ValueError, match="string vs binary"):
        merge_files([a, b], tmp_path / "m.parquet")


def test_merge_widening_error_names_file_and_column(tmp_path):
    a = _write(tmp_path / "a.parquet", big=[2**53 + 1])
    b = _write(tmp_path / "b.parquet", big=[0.5])
    with pytest.raises(ValueError, match=r"a\.parquet.*'big'.*int64.*double"):
        merge_files([a, b], tmp_path / "m.parquet")


def test_merge_suggests_all_text_only_for_type_conflicts(tmp_path):
    def merge_error(left, right, *flags):
        a, b = tmp_path / "a.csv", tmp_path / "b.csv"
        a.write_text(left, encoding="utf-8")
        b.write_text(right, encoding="utf-8")
        args = ["merge", str(a), str(b), str(tmp_path / "m.csv"), *flags, "-o", "plain"]
        result = runner.invoke(app, args)
        assert result.exit_code == 1
        return result.stderr

    assert "--all-text" in merge_error("x\n1\n", "x\nabc\n")
    assert "--all-text" not in merge_error("d,d\n1,2\n", "d,e\n1,2\n")


def test_aligned_diff_ignores_the_type_of_unchanged_columns(tmp_path, monkeypatch):
    left, right = tmp_path / "l.parquet", tmp_path / "r.parquet"
    same = {
        "price": pa.array([Decimal("1.50")] * 4),
        "tags": pa.array([[1]] * 4),
        "kind": pa.array(["a"] * 4).dictionary_encode(),
    }
    _write(left, id=[1, 2, 3, 4], v=[1, 2, 3, 4], **same)
    _write(right, id=[1, 2, 3, 4], v=[1, 2, 3, 9], **same)
    monkeypatch.setattr(reader_mod, "DIFF_MEMORY_ROW_LIMIT", 2)
    monkeypatch.setattr(reader_mod, "_diff_rows_bounded", lambda *a: pytest.fail("left Arrow"))
    assert diff_files(left, right, ["id"], summary_only=True)["changed_count"] == 1


def test_dates_outside_the_python_range_are_readable(tmp_path):
    far = 400_000_000_000_000_000
    path = _write(
        tmp_path / "far.parquet",
        t=pa.array([0, far], pa.timestamp("us")),
        d=pa.array([0, 5_000_000], pa.int32()).cast(pa.date32()),
        n=[1, 2],
    )
    stats = {row["name"]: row for row in MultiFormatReader(str(path)).get_stats()}
    assert stats["n"]["max"] == 2
    assert str(stats["t"]["max"]).startswith("14645-")
    assert str(stats["d"]["max"]).startswith("15659-")
    result = runner.invoke(app, ["head", str(path), "-o", "json"])
    assert result.exit_code == 0
    assert json.loads(result.stdout)["rows"][1]["t"].startswith("14645-")


def test_timestamp_stats_do_not_keep_every_distinct_value(tmp_path):
    path = _write(tmp_path / "t.parquet", t=pa.array([3, 1, 2], pa.timestamp("us")))
    (row,) = MultiFormatReader(str(path)).get_stats()
    assert (row["min"].microsecond, row["max"].microsecond) == (1, 3)
    assert row["cardinality"] is None
    assert row["top_values"] is None


def test_xlsx_keeps_every_digit_of_a_decimal(tmp_path):
    pytest.importorskip("openpyxl")
    pytest.importorskip("python_calamine")
    path = _write(
        tmp_path / "d.parquet",
        id=pa.array([Decimal("12345678901234567890")], pa.decimal128(38, 0)),
        price=pa.array([Decimal("1.5")], pa.decimal128(38, 18)),
    )
    MultiFormatReader(str(path)).convert_file(tmp_path / "d.xlsx")
    (row,) = MultiFormatReader(str(tmp_path / "d.xlsx")).read_head().to_pylist()
    assert row == {"id": "12345678901234567890", "price": 1.5}


@pytest.mark.parametrize(
    ("left", "right"),
    [
        (pa.list_(pa.decimal128(20, 2)), pa.list_(pa.float64())),
        (pa.struct([("p", pa.decimal128(20, 2))]), pa.struct([("p", pa.float64())])),
        (pa.list_(pa.string()), pa.list_(pa.binary())),
    ],
)
def test_merge_refuses_type_conflicts_inside_nested_columns(tmp_path, left, right):
    a = _write(tmp_path / "a.parquet", x=pa.nulls(1, left))
    b = _write(tmp_path / "b.parquet", x=pa.nulls(1, right))
    for pair in ([a, b], [b, a]):
        with pytest.raises(ValueError, match="Incompatible schemas.*x"):
            merge_files(pair, tmp_path / "m.parquet")


@pytest.mark.parametrize("unit", ["s", "ms"])
def test_long_durations_keep_their_unit(tmp_path, unit):
    path = _write(tmp_path / "d.parquet", d=pa.array([10**17], pa.duration(unit)))
    result = runner.invoke(app, ["head", str(path), "-o", "json"])
    assert json.loads(result.stdout)["rows"] == [{"d": f"{10**17} {unit}"}]


def test_xlsx_fractions_stay_numbers(tmp_path):
    pytest.importorskip("openpyxl")
    pytest.importorskip("python_calamine")
    ratio = pa.array([Decimal("0.333333333333333333"), Decimal("1.5")], pa.decimal128(38, 18))
    path = _write(tmp_path / "r.parquet", ratio=ratio)
    MultiFormatReader(str(path)).convert_file(tmp_path / "r.xlsx")
    table = MultiFormatReader(str(tmp_path / "r.xlsx")).read_head()
    assert table.schema.field("ratio").type == pa.float64()


@pytest.mark.parametrize(
    "types",
    [
        [
            pa.struct([("a", pa.int64())]),
            pa.struct([("a", pa.int64()), ("p", pa.decimal128(20, 2))]),
            pa.struct([("a", pa.int64()), ("p", pa.float64())]),
        ],
        [pa.list_(pa.null()), pa.list_(pa.decimal128(20, 2)), pa.list_(pa.float64())],
    ],
)
def test_merge_compares_nested_columns_across_all_inputs(tmp_path, types):
    paths = [
        _write(tmp_path / f"{index}.parquet", x=pa.nulls(1, kind))
        for index, kind in enumerate(types)
    ]
    for order in itertools.permutations(paths):
        with pytest.raises(ValueError, match="Incompatible schemas"):
            merge_files(list(order), tmp_path / "m.parquet")


@pytest.mark.parametrize("zone", ["UTC", "Asia/Shanghai", "+00:00"])
def test_named_zones_work_without_a_zone_database(tmp_path, zone):
    """Windows ships no zone database, so Python cannot look up even "UTC"."""
    moments = pa.array([0, 1_500_000_000, 1], pa.timestamp("ns", zone))
    nested = pa.array([[0], [], None], pa.list_(pa.timestamp("us", zone)))
    path = _write(tmp_path / "z.parquet", t=moments, n=nested)
    code = (
        "import sys; sys.modules['tzdata'] = sys.modules['pytz'] = None;"
        "from parq.cli import app; app()"
    )

    def run(command):
        result = subprocess.run(
            [sys.executable, "-c", code, command, str(path), "-o", "json"],
            env={**os.environ, "PYTHONTZPATH": ""},
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    rows = run("head")["rows"]
    assert [row["t"][:19] for row in rows] == [
        "1970-01-01 00:00:00",
        "1970-01-01 00:00:01",
        "1970-01-01 00:00:00",
    ]
    assert rows[2]["t"] == "1970-01-01 00:00:00.000000001+0000"
    assert rows[0]["t"] == "1970-01-01 00:00:00+00:00"
    assert "1970-01-01 00:00:00+00:00" in str(rows[0]["n"])
    run("stats")
