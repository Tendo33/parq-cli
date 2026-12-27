"""Keyed diff of two in-memory Arrow tables without building Python rows."""

from typing import Any, List, Optional

import pyarrow as pa
import pyarrow.compute as pc

from parq.formats._common import _iter_rows

_INT64_LIMIT = 2**63


def supports_key_type(arrow_type: pa.DataType) -> bool:
    """Return whether Arrow matches keys of this type exactly like Python does.

    Floats and decimals stay in Python, which folds NaN and signed zero.
    """
    return (
        pa.types.is_integer(arrow_type)
        or pa.types.is_string(arrow_type)
        or pa.types.is_large_string(arrow_type)
        or pa.types.is_date(arrow_type)
        or pa.types.is_timestamp(arrow_type)
    )


def supports_value_type(arrow_type: pa.DataType) -> bool:
    """Return whether two cells of this type can be compared in Arrow."""
    return (
        supports_key_type(arrow_type)
        or pa.types.is_null(arrow_type)
        or pa.types.is_boolean(arrow_type)
        or pa.types.is_float32(arrow_type)
        or pa.types.is_float64(arrow_type)
        or pa.types.is_decimal128(arrow_type)
        or pa.types.is_decimal256(arrow_type)
        or pa.types.is_time(arrow_type)
        or pa.types.is_binary(arrow_type)
        or pa.types.is_large_binary(arrow_type)
    )


def changed_mask(left_columns: List[Any], right_columns: List[Any]) -> Any:
    """Mark rows where any cell differs, or return None when every row is equal.

    Null equals null and NaN equals NaN. Each pair of columns must share one
    type accepted by ``supports_value_type``.
    """
    changes = None
    for left, right in zip(left_columns, right_columns, strict=True):
        if left.equals(right):
            continue
        mask = pc.fill_null(pc.not_equal(left, right), False)
        if pa.types.is_floating(left.type):
            both_nan = pc.and_(pc.is_nan(left), pc.is_nan(right))
            mask = pc.and_not(mask, pc.fill_null(both_nan, False))
        mask = pc.or_(mask, pc.xor(pc.is_null(left), pc.is_null(right)))
        changes = mask if changes is None else pc.or_(changes, mask)
    return changes


def _match_keys(left: pa.Table, right: pa.Table, key_columns: List[str]) -> Optional[tuple]:
    """Return one comparable key array per side.

    A composite key becomes one integer per distinct combination. None means
    the combinations do not fit in int64.
    """
    if len(key_columns) == 1:
        name = key_columns[0]
        return left[name].combine_chunks(), right[name].combine_chunks()

    combinations = 1
    left_codes = right_codes = None
    for name in key_columns:
        values = pc.unique(pa.chunked_array(left[name].chunks + right[name].chunks, left[name].type))
        combinations *= max(1, len(values))
        if combinations >= _INT64_LIMIT:
            return None
        left_part = pc.index_in(left[name], value_set=values).cast(pa.int64())
        right_part = pc.index_in(right[name], value_set=values).cast(pa.int64())
        if left_codes is None:
            left_codes, right_codes = left_part, right_part
            continue
        left_codes = pc.add(pc.multiply(left_codes, len(values)), left_part)
        right_codes = pc.add(pc.multiply(right_codes, len(values)), right_part)
    return left_codes.combine_chunks(), right_codes.combine_chunks()


def _smallest_keys(keys: pa.Table, limit: int) -> pa.Table:
    """Return the smallest keys with nulls first, matching the Python ordering."""
    if len(keys) <= limit:
        return keys
    arrays = []
    for column in keys.columns:
        arrays.extend([pc.is_valid(column).cast(pa.int8()), column])
    names = [str(index) for index in range(len(arrays))]
    order = pc.sort_indices(
        pa.table(arrays, names=names), sort_keys=[(name, "ascending") for name in names]
    )
    return keys.take(order.slice(0, limit))


def diff_tables(
    left: pa.Table,
    right: pa.Table,
    key_columns: List[str],
    comparable_columns: List[str],
    limit: int,
    summary_only: bool,
) -> Optional[dict]:
    """Diff two tables by key, or return None when Python has to decide.

    The larger side drives the result order, so samples match the Python path.
    Duplicate keys return None: that path names the offending key.
    ``only_left`` and ``only_right`` hold key tuples for the caller to sort.
    """
    matched_keys = _match_keys(left, right, key_columns)
    if matched_keys is None:
        return None
    for keys in matched_keys:
        if pc.count_distinct(keys, mode="all").as_py() != len(keys):
            return None

    left_is_smaller = len(left) <= len(right)
    if left_is_smaller:
        small, big = left, right
        small_keys, big_keys = matched_keys
    else:
        small, big = right, left
        big_keys, small_keys = matched_keys

    positions = pc.index_in(big_keys, value_set=small_keys)
    found = pc.is_valid(positions)
    big_rows = pc.indices_nonzero(found)
    small_rows = positions.drop_null()
    big_only = pc.indices_nonzero(pc.invert(found))
    small_only = pc.indices_nonzero(pc.invert(pc.is_in(small_keys, value_set=big_keys)))

    changes = changed_mask(
        [big[name].take(big_rows) for name in comparable_columns],
        [small[name].take(small_rows) for name in comparable_columns],
    )
    changed = pa.array([], pa.uint64()) if changes is None else pc.indices_nonzero(changes)

    big_sample: List[tuple] = []
    small_sample: List[tuple] = []
    changed_rows: List[tuple] = []
    if not summary_only:
        big_sample = _rows(big.select(key_columns).take(big_only.slice(0, limit)))
        small_sample = _rows(_smallest_keys(small.select(key_columns).take(small_only), limit))
        sampled = changed.slice(0, limit)
        big_changed = big.take(big_rows.take(sampled))
        small_changed = small.take(small_rows.take(sampled))
        left_changed, right_changed = (
            (small_changed, big_changed) if left_is_smaller else (big_changed, small_changed)
        )
        changed_rows = list(
            zip(
                _rows(big_changed.select(key_columns)),
                _rows(left_changed.select(comparable_columns)),
                _rows(right_changed.select(comparable_columns)),
                strict=True,
            )
        )

    return {
        "only_left_count": len(small_only) if left_is_smaller else len(big_only),
        "only_right_count": len(big_only) if left_is_smaller else len(small_only),
        "changed_count": len(changed),
        "only_left": small_sample if left_is_smaller else big_sample,
        "only_right": big_sample if left_is_smaller else small_sample,
        "changed_rows": changed_rows,
    }


def _rows(table: pa.Table) -> List[tuple]:
    """Materialize a small sample as Python tuples."""
    if table.num_columns == 0:
        return [()] * table.num_rows
    return list(_iter_rows(table))
