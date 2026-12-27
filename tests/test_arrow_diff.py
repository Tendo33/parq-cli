"""The Arrow diff must report exactly what the Python diff reports."""

import random
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import parq.reader as reader_mod
from parq.reader import diff_files


def _random_table(rng: random.Random, rows: int) -> pa.Table:
    ids = rng.sample(range(-60, 60), rows)
    return pa.table(
        {
            "id": pa.array([None if i == 0 else i for i in ids], pa.int64()),
            "name": pa.array([f"é{i % 7}" if i % 5 else None for i in ids], pa.string()),
            "day": pa.array([date(2024, 1, 1 + abs(i) % 28) for i in ids], pa.date32()),
            "score": pa.array(
                [rng.choice([None, float("nan"), 0.0, -0.0, 1.5]) for _ in ids], pa.float64()
            ),
            "flag": pa.array([rng.choice([True, False, None]) for _ in ids], pa.bool_()),
            "at": pa.array(
                [datetime(2024, 1, 1, rng.randrange(2)) for _ in ids], pa.timestamp("us")
            ),
            "price": pa.array(
                [rng.choice([None, Decimal("0.00"), Decimal("-1.50")]) for _ in ids],
                pa.decimal128(12, 2),
            ),
            "wide": pa.array(
                [rng.choice([None, Decimal(10**59), Decimal(10**59 + 1)]) for _ in ids],
                pa.decimal256(60, 0),
            ),
            "blank": pa.nulls(rows),
        }
    )


def _both_paths(monkeypatch, *args, **kwargs):
    """Run one diff in Arrow, then in Python. repr makes NaN comparable."""
    with monkeypatch.context() as patch:
        patch.setattr(
            reader_mod, "_diff_rows_in_memory", lambda *a, **k: pytest.fail("expected Arrow")
        )
        arrow = diff_files(*args, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(reader_mod, "DIFF_ARROW_ROW_LIMIT", -1)
        python = diff_files(*args, **kwargs)
    return repr(arrow), repr(python)


@pytest.mark.parametrize("keys", [["id"], ["id", "name"], ["day", "id"]])
@pytest.mark.parametrize("summary_only", [False, True])
def test_arrow_and_python_diffs_agree(tmp_path, monkeypatch, keys, summary_only):
    rng = random.Random(7)
    left, right = tmp_path / "left.parquet", tmp_path / "right.parquet"
    for rows_left, rows_right in [(40, 60), (60, 40), (50, 50), (0, 5), (5, 0), (0, 0)]:
        pq.write_table(_random_table(rng, rows_left), left)
        pq.write_table(_random_table(rng, rows_right), right)
        for limit in (0, 3, 100):
            arrow, python = _both_paths(
                monkeypatch, left, right, keys, limit=limit, summary_only=summary_only
            )
            assert arrow == python


def test_key_only_diff_agrees(tmp_path, monkeypatch):
    left, right = tmp_path / "left.parquet", tmp_path / "right.parquet"
    pq.write_table(pa.table({"id": [3, 1, 2]}), left)
    pq.write_table(pa.table({"id": [2, 9]}), right)
    arrow, python = _both_paths(monkeypatch, left, right, ["id"])
    assert arrow == python


def test_duplicate_key_is_named(tmp_path):
    path = tmp_path / "dup.parquet"
    pq.write_table(pa.table({"id": [1, 2, 2], "v": [1, 2, 3]}), path)
    with pytest.raises(ValueError, match="Duplicate key found in left input: 2"):
        diff_files(path, path, ["id"])


def test_over_budget_diff_falls_back(tmp_path, monkeypatch):
    left, right = tmp_path / "left.parquet", tmp_path / "right.parquet"
    pq.write_table(pa.table({"id": [1, 2], "v": [1, 2]}), left)
    pq.write_table(pa.table({"id": [1, 2], "v": [1, 9]}), right)
    monkeypatch.setattr(reader_mod, "DIFF_ARROW_BYTE_LIMIT", 40)
    monkeypatch.setattr(reader_mod, "diff_tables", lambda *a: pytest.fail("over budget"))
    assert diff_files(left, right, ["id"])["changed_count"] == 1
