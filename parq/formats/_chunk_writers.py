"""
Chunk writers and streaming split/write utilities for all output formats.
"""

import base64
import gc
import os
import tempfile
from datetime import datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable, List, Optional, Union

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from parq.formats._common import _dump_json, _iter_rows, _to_pylist, _validate_delimiter
from parq.formats._xlsx import _require_openpyxl


# Excel stores numbers with 15 significant digits.
_XLSX_MAX_DIGITS = 15
_XLSX_MAX_ROWS = 1_048_576
_XLSX_MAX_TEXT = 32_767


def _json_text(value: Any) -> str:
    """Render a nested value as JSON text."""

    def fallback(item: Any) -> str:
        if isinstance(item, bytes):
            return base64.b64encode(item).decode("ascii")
        return str(item)

    return _dump_json(value, default=fallback, ensure_ascii=False)


def _nested_columns_as_json(batch: pa.RecordBatch, schema: pa.Schema) -> pa.RecordBatch:
    """Replace nested columns, which CSV cannot hold, with JSON text columns."""
    columns = [
        pa.array(
            [None if value is None else _json_text(value) for value in _to_pylist(column)],
            pa.string(),
        )
        if pa.types.is_nested(column.type)
        else column
        for column in batch.columns
    ]
    return pa.RecordBatch.from_arrays(columns, schema=schema)


def _coerce_output_value(value: Any) -> Any:
    """Turn values Excel cannot store exactly into text."""
    if isinstance(value, (dict, list, tuple)):
        return _json_text(value)
    # Only the integer part decides: long IDs need every digit, while a ratio
    # with many decimals has to stay a number for Excel to add it up.
    if isinstance(value, (int, Decimal)) and abs(value) >= 10**_XLSX_MAX_DIGITS:
        return str(value)
    if isinstance(value, (datetime, time)) and value.tzinfo is not None:
        return str(value)
    return value


def _release_writer(writer: Any) -> None:
    """Close a writer. PyArrow's own writer is closed and dropped here.

    On Windows the file stays locked until that object is destroyed, not merely
    until ``close()`` returns.
    """
    if writer is None:
        return
    inner = getattr(writer, "_writer", None)
    if inner is not None:
        writer._writer = None
        try:
            inner.close()
        except Exception:
            pass
        del inner
        return
    try:
        writer.close()
    except Exception:
        pass


def _unlink_output(path: Path) -> None:
    """Delete a staged file. A second try runs after GC, for Windows file locks."""
    try:
        path.unlink()
        return
    except FileNotFoundError:
        return
    except OSError:
        pass
    gc.collect()
    try:
        path.unlink()
    except (FileNotFoundError, OSError):
        pass


def _cleanup_split_files(writers: List[Any], created_paths: List[Path]) -> None:
    """Close writers and delete staged temp files on failure.

    The caller must put its only reference in ``writers`` and then drop its own
    variable. This function clears that list before deleting the files.
    """
    for index in range(len(writers)):
        _release_writer(writers[index])
        writers[index] = None
    gc.collect()
    for path in created_paths:
        _unlink_output(path)


def _publish_staged_outputs(staged: List[tuple[Path, Path]]) -> None:
    """Move staged split parts onto their final paths after every part is complete."""
    for final_path, temp_path in staged:
        os.replace(temp_path, final_path)


class _CsvChunkWriter:
    """Incremental CSV/TSV writer backed by PyArrow CSVWriter."""

    def __init__(self, output_path: Path, schema: pa.Schema, delimiter: str = ","):
        _validate_delimiter(delimiter)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        self._has_nested = any(pa.types.is_nested(field.type) for field in schema)
        self._schema = pa.schema(
            [
                field.with_type(pa.string()) if pa.types.is_nested(field.type) else field
                for field in schema
            ]
        )
        self._writer = pacsv.CSVWriter(
            output_path,
            self._schema,
            write_options=pacsv.WriteOptions(delimiter=delimiter),
        )

    def write_batch(self, batch: pa.RecordBatch) -> None:
        if self._has_nested:
            batch = _nested_columns_as_json(batch, self._schema)
        self._writer.write(batch)

    def close(self) -> None:
        writer = self._writer
        self._writer = None
        if writer is not None:
            writer.close()


class _XlsxChunkWriter:
    """Incremental XLSX writer using openpyxl write-only mode."""

    def __init__(self, output_path: Path, schema: pa.Schema):
        openpyxl = _require_openpyxl()
        self._output_path = output_path
        self._output_path.parent.mkdir(parents=True, exist_ok=True)
        self._workbook = openpyxl.Workbook(write_only=True)
        self._worksheet = self._workbook.create_sheet()
        self._cell_class = openpyxl.cell.WriteOnlyCell
        self._rows = 1
        self._worksheet.append([self._cell(name) for name in schema.names])

    def _cell(self, value: Any) -> Any:
        """Prepare one value, keeping text as text.

        openpyxl turns ``=...`` into a formula and ``#N/A`` into an error, and
        cuts long text short without saying so.
        """
        value = _coerce_output_value(value)
        if not isinstance(value, str):
            return value
        if len(value) > _XLSX_MAX_TEXT:
            raise ValueError(
                f"XLSX cells hold at most {_XLSX_MAX_TEXT:,} characters, got {len(value):,}. "
                "Write to Parquet or CSV instead."
            )
        if value[:1] not in ("=", "#"):
            return value
        cell = self._cell_class(self._worksheet, value=value)
        cell.data_type = "s"
        return cell

    def write_batch(self, batch: pa.RecordBatch) -> None:
        self._rows += len(batch)
        if self._rows > _XLSX_MAX_ROWS:
            raise ValueError(
                f"XLSX sheets hold at most {_XLSX_MAX_ROWS - 1:,} data rows. "
                "Write to Parquet or CSV, or use parq split --record-count."
            )
        for row in _iter_rows(batch):
            self._worksheet.append([self._cell(value) for value in row])

    def close(self) -> None:
        self._workbook.save(self._output_path)
        self._workbook.close()


def _open_chunk_writer(
    output_path: Path, schema: pa.Schema, compression: Optional[str] = None
) -> Any:
    """Open incremental writer for supported output suffixes."""
    suffix = output_path.suffix.lower()
    if suffix == ".parquet":
        output_path.parent.mkdir(parents=True, exist_ok=True)
        return pq.ParquetWriter(output_path, schema, compression=compression or "SNAPPY")
    if suffix == ".csv":
        return _CsvChunkWriter(output_path, schema, delimiter=",")
    if suffix == ".tsv":
        return _CsvChunkWriter(output_path, schema, delimiter="\t")
    if suffix == ".xlsx":
        return _XlsxChunkWriter(output_path, schema)
    raise ValueError(f"Unsupported output file format: {suffix or '<none>'}")


def _reject_output_matching_input(
    output_path: Path, input_paths: Iterable[Union[str, Path]]
) -> None:
    """Refuse to write onto an input file (``--force`` would delete it first)."""
    if not output_path.exists():
        return
    for input_path in input_paths:
        try:
            same = output_path.samefile(input_path)
        except OSError:
            continue
        if same:
            raise ValueError(f"Output file must not be one of the inputs: {output_path}")


def _resolve_output_files(
    output_pattern: str,
    num_files: int,
    force: bool = False,
    input_path: Optional[Path] = None,
) -> List[Path]:
    """Validate output pattern and preflight all output file paths."""
    _validate_output_pattern(output_pattern)
    output_files = [Path(output_pattern % i) for i in range(num_files)]
    if input_path is not None:
        for output_path in output_files:
            _reject_output_matching_input(output_path, [input_path])
    if not force:
        for output_path in output_files:
            if output_path.exists():
                raise FileExistsError(f"Output file already exists: {output_path}")
    return output_files


def _validate_output_pattern(output_pattern: str) -> None:
    """Validate a printf-style output pattern."""
    try:
        output_pattern % 0
    except (TypeError, ValueError) as e:
        raise ValueError(f"Invalid output pattern format: {e}") from e


def _open_validated_output_path(
    output_pattern: str, index: int, force: bool = False, input_path: Optional[Path] = None
) -> Path:
    """Resolve one output path from a pattern and reject existing targets unless force."""
    output_path = Path(output_pattern % index)
    if input_path is not None:
        _reject_output_matching_input(output_path, [input_path])
    if output_path.exists() and not force:
        raise FileExistsError(f"Output file already exists: {output_path}")
    return output_path


def _split_batches_to_files(
    batches: Iterable[pa.RecordBatch],
    schema: pa.Schema,
    output_files: List[Path],
    chunk_sizes: List[int],
    total_rows: int,
    progress_callback: Optional[Callable[[int, int], None]] = None,
    compression: Optional[str] = None,
) -> List[Path]:
    """Stream record batches into split output files with cleanup on failure.

    Parts are written beside the destination and moved into place only after every
    part has been closed, so a failed ``--force`` split leaves existing files alone.
    """
    staged_outputs: List[tuple[Path, Path]] = []
    temp_paths: List[Path] = []
    current_writer: Optional[Any] = None

    def open_staged_writer(final_path: Path) -> Any:
        temp_path = _temporary_output_path(final_path)
        temp_paths.append(temp_path)
        staged_outputs.append((final_path, temp_path))
        return _open_chunk_writer(temp_path, schema, compression=compression)

    try:
        current_file_idx = 0
        current_file_rows = 0
        target_rows_for_current_file = chunk_sizes[current_file_idx]
        rows_processed = 0
        current_writer = open_staged_writer(output_files[current_file_idx])

        for batch in batches:
            batch_offset = 0
            while batch_offset < len(batch):
                rows_remaining_in_file = target_rows_for_current_file - current_file_rows
                rows_to_write = min(rows_remaining_in_file, len(batch) - batch_offset)
                slice_batch = (
                    batch
                    if rows_to_write == len(batch) and batch_offset == 0
                    else batch.slice(batch_offset, rows_to_write)
                )
                current_writer.write_batch(slice_batch)

                batch_offset += rows_to_write
                current_file_rows += rows_to_write
                rows_processed += rows_to_write

                if progress_callback:
                    progress_callback(rows_processed, total_rows)

                if (
                    current_file_rows >= target_rows_for_current_file
                    and current_file_idx < len(output_files) - 1
                ):
                    current_writer.close()
                    current_file_idx += 1
                    current_file_rows = 0
                    target_rows_for_current_file = chunk_sizes[current_file_idx]
                    current_writer = open_staged_writer(output_files[current_file_idx])

        if current_writer is not None:
            current_writer.close()
            current_writer = None
        _publish_staged_outputs(staged_outputs)
    except Exception:
        held_writers = [current_writer]
        current_writer = None
        _cleanup_split_files(held_writers, temp_paths)
        raise

    return output_files


def _stream_split_by_record_count(
    batches: Iterable[pa.RecordBatch],
    schema: pa.Schema,
    output_pattern: str,
    record_count: int,
    progress_callback: Optional[Callable[[int, int], None]] = None,
    compression: Optional[str] = None,
    force: bool = False,
    input_path: Optional[Path] = None,
) -> tuple[List[Path], int]:
    """Split batches in a single pass when chunking by record count."""
    if record_count <= 0:
        raise ValueError("record_count must be positive")

    _validate_output_pattern(output_pattern)
    staged_outputs: List[tuple[Path, Path]] = []
    temp_paths: List[Path] = []
    current_writer: Optional[Any] = None
    current_rows = 0
    rows_processed = 0
    current_file_idx = 0

    try:
        for batch in batches:
            batch_offset = 0
            while batch_offset < len(batch):
                if current_writer is None:
                    output_path = _open_validated_output_path(
                        output_pattern, current_file_idx, force=force, input_path=input_path
                    )
                    temp_path = _temporary_output_path(output_path)
                    temp_paths.append(temp_path)
                    staged_outputs.append((output_path, temp_path))
                    current_writer = _open_chunk_writer(
                        temp_path, schema, compression=compression
                    )
                    current_rows = 0

                rows_remaining = record_count - current_rows
                rows_to_write = min(rows_remaining, len(batch) - batch_offset)
                slice_batch = (
                    batch
                    if rows_to_write == len(batch) and batch_offset == 0
                    else batch.slice(batch_offset, rows_to_write)
                )
                current_writer.write_batch(slice_batch)
                batch_offset += rows_to_write
                current_rows += rows_to_write
                rows_processed += rows_to_write

                if progress_callback is not None:
                    # Total row count is unknown in this single pass. 0 keeps the
                    # progress bar indeterminate instead of pinning it at 100%.
                    progress_callback(rows_processed, 0)

                if current_rows >= record_count:
                    current_writer.close()
                    current_writer = None
                    current_file_idx += 1

        if current_writer is not None:
            current_writer.close()
            current_writer = None
        if rows_processed == 0:
            raise ValueError("Cannot split empty file")
        _publish_staged_outputs(staged_outputs)
    except Exception:
        held_writers = [current_writer]
        current_writer = None
        _cleanup_split_files(held_writers, temp_paths)
        raise

    return [final_path for final_path, _temp_path in staged_outputs], rows_processed


def _temporary_output_path(output_path: Path) -> Path:
    """Create an empty temp path next to the destination so replace stays on one filesystem.

    The temp file keeps the destination suffix. Writers choose a format from that suffix.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{output_path.name}.", dir=output_path.parent)
    os.close(fd)
    raw_path = Path(tmp_name)
    if not output_path.suffix:
        raw_path.unlink()
        return raw_path
    temporary_path = raw_path.with_name(raw_path.name + output_path.suffix)
    raw_path.rename(temporary_path)
    temporary_path.unlink()
    return temporary_path


def _write_batches_to_output(
    batches: Iterable[pa.RecordBatch],
    schema: pa.Schema,
    output_path: Path,
    compression: Optional[str] = None,
    force: bool = False,
    progress_callback: Optional[Callable[[int, int], None]] = None,
    total_rows: int = 0,
) -> int:
    """Write a batch iterator to a single output file.

    The destination is replaced only after the temp file is complete, so a failed
    ``--force`` write leaves the previous file in place.
    """
    if output_path.exists() and not force:
        raise FileExistsError(f"Output file already exists: {output_path}")

    tmp_path = _temporary_output_path(output_path)
    writer: Any = None
    try:
        writer = _open_chunk_writer(tmp_path, schema, compression=compression)
        rows_written = 0
        for batch in batches:
            writer.write_batch(batch)
            rows_written += len(batch)
            if progress_callback is not None:
                progress_callback(rows_written, total_rows)
        writer.close()
        writer = None
        os.replace(tmp_path, output_path)
        return rows_written
    except Exception:
        held_writers = [writer]
        writer = None
        _cleanup_split_files(held_writers, [tmp_path])
        raise
