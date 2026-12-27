"""Lightweight output formatters that bypass Rich for fast CLI output."""

import csv
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import pyarrow as pa

from parq.formats._common import _dump_json, _iter_rows, _unique_names


def summarize_binary(value: Any) -> Any:
    """Replace raw binary payloads (also inside structs/lists) with a short summary."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<binary {len(bytes(value))} bytes>"
    if isinstance(value, dict):
        return {key: summarize_binary(item) for key, item in value.items()}
    if isinstance(value, list):
        return [summarize_binary(item) for item in value]
    if isinstance(value, tuple):
        return tuple(summarize_binary(item) for item in value)
    return value


class PlainOutputFormatter:
    """Tab-separated plain text output with minimal overhead."""

    @staticmethod
    def _writer() -> csv.writer:
        return csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")

    @staticmethod
    def _normalize_value(value: Any) -> Any:
        if value is None:
            return ""
        if isinstance(value, (bytes, bytearray, memoryview, dict, list, tuple)):
            value = summarize_binary(value)
            if not isinstance(value, str):
                value = str(value)
        if isinstance(value, str):
            return (
                value.replace("\\", "\\\\")
                .replace("\t", "\\t")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
            )
        return value

    @staticmethod
    def print_metadata(metadata_dict: Dict[str, Any]) -> None:
        writer = PlainOutputFormatter._writer()
        for key, value in metadata_dict.items():
            writer.writerow([key, PlainOutputFormatter._normalize_value(value)])

    @staticmethod
    def print_schema(schema_info: List[Dict[str, Any]]) -> None:
        writer = PlainOutputFormatter._writer()
        writer.writerow(["name", "type", "nullable"])
        for col in schema_info:
            writer.writerow(
                [
                    PlainOutputFormatter._normalize_value(col["name"]),
                    PlainOutputFormatter._normalize_value(col["type"]),
                    col["nullable"],
                ]
            )

    @staticmethod
    def print_table(arrow_table: pa.Table, title: str = "") -> None:
        del title
        writer = PlainOutputFormatter._writer()
        writer.writerow(arrow_table.column_names)
        normalize = PlainOutputFormatter._normalize_value
        writer.writerows([normalize(value) for value in row] for row in _iter_rows(arrow_table))

    @staticmethod
    def print_count(count: int) -> None:
        print(count)

    @staticmethod
    def print_error(message: str, file_path: Optional[str] = None) -> None:
        if file_path and file_path not in message:
            message = f"{file_path}: {message}"
        print(f"Error: {message}", file=sys.stderr)

    @staticmethod
    def print_stats(stats_rows: List[Dict[str, Any]]) -> None:
        writer = PlainOutputFormatter._writer()
        writer.writerow(
            [
                "name",
                "type",
                "count",
                "null_count",
                "min",
                "max",
                "mean",
                "cardinality",
                "top_values",
            ]
        )
        for row in stats_rows:
            import json as _json

            top_values = row.get("top_values")
            top_str = _json.dumps(top_values) if top_values else ""
            writer.writerow(
                [
                    PlainOutputFormatter._normalize_value(row["name"]),
                    PlainOutputFormatter._normalize_value(row["type"]),
                    row["count"],
                    row["null_count"],
                    PlainOutputFormatter._normalize_value(row["min"]),
                    PlainOutputFormatter._normalize_value(row["max"]),
                    PlainOutputFormatter._normalize_value(row["mean"]),
                    PlainOutputFormatter._normalize_value(row.get("cardinality")),
                    top_str,
                ]
            )

    @staticmethod
    def print_diff_result(diff_result: Dict[str, Any]) -> None:
        writer = PlainOutputFormatter._writer()
        for key in [
            "row_count_delta",
            "only_left_count",
            "only_right_count",
            "changed_count",
        ]:
            writer.writerow([key, PlainOutputFormatter._normalize_value(diff_result[key])])
        for item in diff_result.get("schema_type_mismatches") or []:
            writer.writerow(
                [
                    "schema_type_mismatch",
                    PlainOutputFormatter._normalize_value(item["column"]),
                    PlainOutputFormatter._normalize_value(item["left_type"]),
                    PlainOutputFormatter._normalize_value(item["right_type"]),
                ]
            )

    @staticmethod
    def print_convert_result(
        source_file: Path,
        output_file: Path,
        total_rows: int,
        elapsed_time: float,
    ) -> None:
        writer = PlainOutputFormatter._writer()
        writer.writerow(["source", PlainOutputFormatter._normalize_value(str(source_file))])
        writer.writerow(["output", PlainOutputFormatter._normalize_value(str(output_file))])
        writer.writerow(["total_rows", total_rows])
        writer.writerow(["elapsed", f"{elapsed_time:.2f}s"])

    @staticmethod
    def print_merge_result(
        input_files: List[Path],
        output_file: Path,
        total_rows: int,
        elapsed_time: float,
    ) -> None:
        writer = PlainOutputFormatter._writer()
        writer.writerow(["inputs", len(input_files)])
        writer.writerow(["output", PlainOutputFormatter._normalize_value(str(output_file))])
        writer.writerow(["total_rows", total_rows])
        writer.writerow(["elapsed", f"{elapsed_time:.2f}s"])

    @staticmethod
    def print_split_result(
        source_file: Path,
        output_files: List[Path],
        total_rows: int,
        elapsed_time: float,
    ) -> None:
        writer = PlainOutputFormatter._writer()
        writer.writerow(["source", PlainOutputFormatter._normalize_value(str(source_file))])
        writer.writerow(["total_rows", total_rows])
        writer.writerow(["output_files", len(output_files)])
        writer.writerow(["elapsed", f"{elapsed_time:.2f}s"])
        for output_file in output_files:
            writer.writerow(["file", PlainOutputFormatter._normalize_value(str(output_file))])


class JsonOutputFormatter:
    """JSON output with minimal formatting overhead."""

    @staticmethod
    def print_metadata(metadata_dict: Dict[str, Any]) -> None:
        print(_dump_json(metadata_dict, default=str))

    @staticmethod
    def print_schema(schema_info: List[Dict[str, Any]]) -> None:
        print(_dump_json({"columns": schema_info}, default=str))

    @staticmethod
    def print_table(arrow_table: pa.Table, title: str = "") -> None:
        del title
        names = _unique_names(arrow_table.column_names)
        rows = [
            {name: summarize_binary(value) for name, value in zip(names, row, strict=True)}
            for row in _iter_rows(arrow_table)
        ]
        print(_dump_json({"rows": rows}, default=str))

    @staticmethod
    def print_count(count: int) -> None:
        print(_dump_json({"count": count}))

    @staticmethod
    def print_error(message: str, file_path: Optional[str] = None) -> None:
        payload: Dict[str, Any] = {"error": message}
        if file_path is not None:
            payload["file_path"] = file_path
        print(_dump_json(payload), file=sys.stderr)

    @staticmethod
    def print_stats(stats_rows: List[Dict[str, Any]]) -> None:
        print(_dump_json({"columns": stats_rows}, default=str))

    @staticmethod
    def print_diff_result(diff_result: Dict[str, Any]) -> None:
        print(_dump_json(diff_result, default=str))

    @staticmethod
    def print_convert_result(
        source_file: Path,
        output_file: Path,
        total_rows: int,
        elapsed_time: float,
    ) -> None:
        print(
            json.dumps(
                {
                    "source": str(source_file),
                    "output": str(output_file),
                    "total_rows": total_rows,
                    "elapsed_seconds": round(elapsed_time, 2),
                }
            )
        )

    @staticmethod
    def print_merge_result(
        input_files: List[Path],
        output_file: Path,
        total_rows: int,
        elapsed_time: float,
    ) -> None:
        print(
            json.dumps(
                {
                    "inputs": [str(path) for path in input_files],
                    "output": str(output_file),
                    "total_rows": total_rows,
                    "elapsed_seconds": round(elapsed_time, 2),
                }
            )
        )

    @staticmethod
    def print_split_result(
        source_file: Path,
        output_files: List[Path],
        total_rows: int,
        elapsed_time: float,
    ) -> None:
        print(
            json.dumps(
                {
                    "source": str(source_file),
                    "total_rows": total_rows,
                    "output_files": [str(path) for path in output_files],
                    "elapsed_seconds": round(elapsed_time, 2),
                }
            )
        )
