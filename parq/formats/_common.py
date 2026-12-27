"""
Shared utilities, data structures, and statistics functions used across
all format-specific reader modules.
"""

import codecs
import heapq
import json
import math
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Dict, Iterable, Iterator, List, Optional, Union

import pyarrow as pa
import pyarrow.compute as pc

FAST_PATH_ROWS_MULTIPLIER = 10


def _validate_encoding(encoding: str) -> str:
    """Return a text encoding name PyArrow can use, or raise ValueError.

    A text encoding can encode a newline. Byte transforms such as ``rot_13``
    cannot. ``punycode`` can encode text, but PyArrow passes a Buffer into the
    decoder and that codec then raises AttributeError.
    """
    normalized = encoding.strip()
    try:
        "\n".encode(normalized)
        codecs.getdecoder(normalized)(pa.py_buffer(b"\n"))
    except (LookupError, UnicodeEncodeError, AttributeError, TypeError) as exc:
        raise ValueError(f"Unknown encoding: {encoding}") from exc
    except UnicodeError:
        # The codec accepted the buffer and rejected these bytes. utf-16 does
        # this for a lone newline; it is still a real text encoding.
        return normalized
    return normalized


def _validate_delimiter(delimiter: str) -> None:
    """Reject delimiters PyArrow cannot use as one ASCII field separator."""
    if len(delimiter) != 1 or not delimiter.isascii() or ord(delimiter) == 0:
        raise ValueError(f"delimiter must be a single ASCII character, got {delimiter!r}")


def _to_pylist(array: Union[pa.Array, pa.ChunkedArray]) -> List[Any]:
    """Convert a column to Python values, keeping times Python cannot hold as text.

    Python datetimes stop at microseconds and at year 9999, so PyArrow raises
    for a finer or later value. It also raises, with an error that depends on its
    version, for a named time zone on a system without a zone database (Windows).
    """
    try:
        return array.to_pylist()
    except (ValueError, OverflowError, LookupError):
        # Fall back per value: one value must render the same in every batch.
        return [_scalar_to_python(scalar) for scalar in array]


@lru_cache(maxsize=None)
def _zone_is_missing(zone: str) -> bool:
    try:
        pa.scalar(0, pa.timestamp("s", zone)).as_py()
    except (ValueError, LookupError):
        return True
    return False


def _scalar_to_python(scalar: pa.Scalar) -> Any:
    """Convert one value, rendering only the parts Python cannot hold as text."""
    if pa.types.is_timestamp(scalar.type) and scalar.type.tz and _zone_is_missing(scalar.type.tz):
        # The same instant in UTC; a fixed offset needs no zone database.
        scalar = scalar.cast(pa.timestamp(scalar.type.unit, "+00:00"))
    try:
        return scalar.as_py()
    except (ValueError, OverflowError, LookupError):
        if isinstance(scalar, pa.StructScalar):
            return {name: _scalar_to_python(value) for name, value in scalar.items()}
        if isinstance(scalar, pa.MapScalar):
            return [tuple(_scalar_to_python(entry).values()) for entry in scalar.values]
        if isinstance(scalar, (pa.ListScalar, pa.LargeListScalar, pa.FixedSizeListScalar)):
            return [_scalar_to_python(value) for value in scalar.values]
        if pa.types.is_duration(scalar.type):
            return f"{scalar.value} {scalar.type.unit}"
        if _is_temporal_type(scalar.type):
            try:
                return scalar.cast(pa.string()).as_py()
            except pa.ArrowInvalid:
                # Older PyArrow cannot format fixed offsets, so write UTC itself.
                utc = scalar.cast(pa.timestamp(scalar.type.unit))
                return f"{utc.cast(pa.string()).as_py()}+0000"
        raise


def _iter_rows(data: Union[pa.Table, pa.RecordBatch]) -> Iterator[tuple[Any, ...]]:
    """Yield rows by column position, so repeated column names keep their own values."""
    batches = data.to_batches() if isinstance(data, pa.Table) else [data]
    for batch in batches:
        if batch.num_columns == 0:
            yield from (() for _ in range(len(batch)))
            continue
        yield from zip(*(_to_pylist(column) for column in batch.columns), strict=True)


def _unique_names(names: List[str]) -> List[str]:
    """Suffix repeated names (``d``, ``d_2``) without colliding with a real column."""
    taken = set(names)
    seen: set[str] = set()
    result = []
    for name in names:
        unique = name
        suffix = 2
        while unique in seen or (unique != name and unique in taken):
            unique = f"{name}_{suffix}"
            suffix += 1
        seen.add(unique)
        result.append(unique)
    return result


def _finite_json(value: Any) -> Any:
    """Replace NaN and infinity, which JSON has no literal for, with None."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: _finite_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_finite_json(item) for item in value]
    return value


def _dump_json(payload: Any, **kwargs: Any) -> str:
    """Serialize to standard JSON, walking the payload only when it needs repair."""
    try:
        return json.dumps(payload, allow_nan=False, **kwargs)
    except ValueError:
        return json.dumps(_finite_json(payload), allow_nan=False, **kwargs)


@dataclass
class _InputMetadata:
    """Cached input metadata for lazily-scanned non-parquet sources."""

    headers: tuple[str, ...]
    schema: pa.Schema
    num_rows: Optional[int] = None
    schema_complete: bool = False


def _validate_preview_params(n: int, schema: pa.Schema, columns: Optional[List[str]]) -> None:
    """Validate preview parameters shared by multiple readers."""
    if n < 0:
        raise ValueError(f"n must be non-negative, got {n}")
    if columns is not None:
        if len(columns) == 0:
            raise ValueError("columns cannot be empty")
        missing = [c for c in columns if c not in schema.names]
        if missing:
            raise ValueError(f"Columns not found in schema: {missing}")
        _reject_ambiguous_columns(schema, columns)


def _create_empty_table(schema: pa.Schema, columns: Optional[List[str]] = None) -> pa.Table:
    """Create an empty table with source schema or selected columns."""
    selected_schema = _select_schema(schema, columns)
    fields = list(selected_schema)
    arrays = [pa.array([], type=field.type) for field in fields]
    names = [field.name for field in fields]
    return pa.Table.from_arrays(arrays, names=names)


def _reject_ambiguous_columns(schema: pa.Schema, columns: List[str]) -> None:
    """Refuse name-based selection when the schema repeats a requested name."""
    duplicated = [
        column for column in dict.fromkeys(columns) if schema.names.count(column) > 1
    ]
    if duplicated:
        raise ValueError(
            "Column names are duplicated and cannot be selected by name: "
            f"{duplicated}"
        )


def _select_schema(schema: pa.Schema, columns: Optional[List[str]] = None) -> pa.Schema:
    """Return full schema or selected-column schema."""
    if columns is None:
        return schema
    _reject_ambiguous_columns(schema, columns)
    return pa.schema([schema.field(column) for column in columns])


def _table_schema_info(schema: pa.Schema) -> List[dict]:
    """Convert Arrow schema to formatter-compatible schema info structure."""
    return [
        {"name": field.name, "type": str(field.type), "nullable": field.nullable}
        for field in schema
    ]


def _resolve_split_shape(
    total_rows: int,
    file_count: Optional[int] = None,
    record_count: Optional[int] = None,
) -> List[int]:
    """Resolve split chunk sizes with existing validation semantics."""
    if file_count is None and record_count is None:
        raise ValueError("Either file_count or record_count must be specified")
    if file_count is not None and record_count is not None:
        raise ValueError("file_count and record_count are mutually exclusive")
    if total_rows == 0:
        raise ValueError("Cannot split empty file")

    if file_count is not None:
        if file_count <= 0:
            raise ValueError("file_count must be positive")
        if file_count > total_rows:
            raise ValueError("file_count cannot exceed total rows")
        base_rows = total_rows // file_count
        remainder = total_rows % file_count
        return [base_rows + (1 if i < remainder else 0) for i in range(file_count)]

    assert record_count is not None
    if record_count <= 0:
        raise ValueError("record_count must be positive")
    full_chunks, remainder = divmod(total_rows, record_count)
    chunk_sizes = [record_count] * full_chunks
    if remainder:
        chunk_sizes.append(remainder)
    return chunk_sizes


def _collect_head_from_batches(
    batches: Iterable[pa.RecordBatch],
    n: int,
    schema: pa.Schema,
) -> pa.Table:
    """Collect first n rows from a batch iterator."""
    if n == 0:
        return _create_empty_table(schema)
    collected_batches: list[pa.RecordBatch] = []
    rows_collected = 0
    for batch in batches:
        if rows_collected >= n:
            break
        rows_to_take = min(n - rows_collected, len(batch))
        collected_batches.append(
            batch if rows_to_take == len(batch) else batch.slice(0, rows_to_take)
        )
        rows_collected += rows_to_take
        if rows_collected >= n:
            break
    if not collected_batches:
        return _create_empty_table(schema)
    return pa.Table.from_batches(collected_batches, schema=schema)


def _collect_tail_from_batches(
    batches: Iterable[pa.RecordBatch],
    n: int,
    schema: pa.Schema,
) -> pa.Table:
    """Collect the last n rows from trailing Arrow batches."""
    if n == 0:
        return _create_empty_table(schema)
    kept: list[pa.RecordBatch] = []
    kept_rows = 0
    first_live = 0
    for batch in batches:
        if len(batch) == 0:
            continue
        kept.append(batch)
        kept_rows += len(batch)
        while len(kept) - first_live > 1 and kept_rows - len(kept[first_live]) >= n:
            kept_rows -= len(kept[first_live])
            first_live += 1
    if kept_rows == 0:
        return _create_empty_table(schema)
    if first_live:
        del kept[:first_live]
    table = pa.Table.from_batches(kept, schema=schema)
    if kept_rows > n:
        return table.slice(kept_rows - n, n)
    return table


def _collect_preview_from_batches(
    batches: Iterable[pa.RecordBatch],
    n: int,
    schema: pa.Schema,
    from_tail: bool = False,
) -> pa.Table:
    """Collect a preview window from a batch iterator without full materialization."""
    if from_tail:
        return _collect_tail_from_batches(batches, n, schema)
    return _collect_head_from_batches(batches, n, schema)


def _is_numeric_type(arrow_type: pa.DataType) -> bool:
    """Return True for types that support min/max/mean statistics."""
    return (
        pa.types.is_integer(arrow_type)
        or pa.types.is_floating(arrow_type)
        or pa.types.is_decimal(arrow_type)
    )


def _is_categorical_type(arrow_type: pa.DataType) -> bool:
    """Return True for types that benefit from value-count cardinality stats."""
    return (
        pa.types.is_string(arrow_type)
        or pa.types.is_large_string(arrow_type)
        or pa.types.is_boolean(arrow_type)
        or pa.types.is_date(arrow_type)
        or pa.types.is_time(arrow_type)
        or (pa.types.is_dictionary(arrow_type) and pa.types.is_string(arrow_type.value_type))
    )


def _is_temporal_type(arrow_type: pa.DataType) -> bool:
    """Return True for types that have an earliest and a latest value."""
    return (
        pa.types.is_date(arrow_type)
        or pa.types.is_time(arrow_type)
        or pa.types.is_timestamp(arrow_type)
    )


def _numeric_values_for_stats(array: pa.Array) -> pa.Array:
    """Drop nulls and NaN so min, max, and mean describe the remaining numbers."""
    if pa.types.is_floating(array.type):
        keep = pc.and_(pc.invert(pc.is_null(array)), pc.invert(pc.is_nan(array)))
        return pc.filter(array, keep)
    return pc.drop_null(array)


def _compute_stats_from_batches(
    batches: Iterable[pa.RecordBatch],
    schema: pa.Schema,
    limit: int = 50,
    top_n: int = 5,
) -> List[Dict[str, Any]]:
    """Compute column stats incrementally from batches without full materialization."""
    if limit < 0:
        raise ValueError(f"limit must be non-negative, got {limit}")
    if top_n < 0:
        raise ValueError(f"top_n must be non-negative, got {top_n}")
    tracked_fields = list(schema)[:limit]
    # A list, not a dict by name: column names can repeat.
    stats: List[Dict[str, Any]] = []
    for field in tracked_fields:
        is_numeric = _is_numeric_type(field.type)
        is_categorical = _is_categorical_type(field.type)
        stats.append({
            "name": field.name,
            "type": str(field.type),
            "count": 0,
            "null_count": 0,
            "min": None,
            "max": None,
            "_sum": 0,
            "mean": None,
            "cardinality": None,
            "top_values": None,
            "_numeric": is_numeric,
            "_categorical": is_categorical,
            "_value_counts": {} if is_categorical else None,
            "_finite": 0,
        })

    for batch in batches:
        for index, state in enumerate(stats):
            array = batch.column(index)
            if state["_categorical"] and pa.types.is_dictionary(array.type):
                array = array.dictionary_decode()
            state["null_count"] += array.null_count
            state["count"] += len(array) - array.null_count

            if state["_numeric"] and len(array) > array.null_count:
                numeric_values = _numeric_values_for_stats(array)
                if len(numeric_values) == 0:
                    continue
                bounds = pc.min_max(numeric_values)
                batch_min = bounds["min"].as_py()
                batch_max = bounds["max"].as_py()
                batch_sum = pc.sum(numeric_values).as_py()
                state["_finite"] += len(numeric_values)
                if state["min"] is None or (batch_min is not None and batch_min < state["min"]):
                    state["min"] = batch_min
                if state["max"] is None or (batch_max is not None and batch_max > state["max"]):
                    state["max"] = batch_max
                if batch_sum is not None:
                    state["_sum"] += batch_sum

            elif _is_temporal_type(array.type) and len(array) > array.null_count:
                bounds = pc.min_max(array)
                if state["min"] is None or pc.less(bounds["min"], state["min"]).as_py():
                    state["min"] = bounds["min"]
                if state["max"] is None or pc.greater(bounds["max"], state["max"]).as_py():
                    state["max"] = bounds["max"]

            # Timestamps are left out: they are close to unique per row, so
            # counting them would hold the whole column in memory.
            if state["_categorical"] and len(array) > 0:
                vc = pc.value_counts(array)
                values_list = _to_pylist(vc.field("values"))
                counts_list = vc.field("counts").to_pylist()
                value_counts = state["_value_counts"]
                for value, count in zip(values_list, counts_list, strict=True):
                    if value is None:
                        continue
                    key = str(value)
                    value_counts[key] = value_counts.get(key, 0) + int(count)

    results = []
    for field, state in zip(tracked_fields, stats, strict=True):
        if _is_temporal_type(field.type) and state["min"] is not None:
            state["min"] = _scalar_to_python(state["min"])
            state["max"] = _scalar_to_python(state["max"])
        if state["_numeric"] and state["_finite"] > 0:
            state["mean"] = state["_sum"] / state["_finite"]
        if state["_categorical"] and state["_value_counts"] is not None:
            vc_map = state["_value_counts"]
            state["cardinality"] = len(vc_map)
            top_values = heapq.nlargest(top_n, vc_map.items(), key=lambda item: item[1])
            state["top_values"] = [
                {"value": value, "count": count} for value, count in top_values
            ]
        for key in ("_sum", "_numeric", "_categorical", "_value_counts", "_finite"):
            state.pop(key, None)
        results.append(state)
    return results
