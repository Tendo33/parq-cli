"""
Tests for ParquetReader.
"""

import math
from pathlib import Path

import pytest
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from parq.reader import MultiFormatReader, ParquetReader, diff_files


class TestParquetReader:
    """Test ParquetReader functionality."""

    def test_reader_initialization(self, sample_parquet_file):
        """Test reader can be initialized with valid file."""
        reader = ParquetReader(str(sample_parquet_file))
        assert reader.file_path.exists()

    def test_file_not_found(self):
        """Test reader raises error for non-existent file."""
        with pytest.raises(FileNotFoundError):
            ParquetReader("nonexistent.parquet")

    def test_get_metadata(self, sample_parquet_file):
        """Test metadata retrieval."""
        reader = ParquetReader(str(sample_parquet_file))
        metadata = reader.get_metadata_dict()

        assert metadata["num_rows"] == 5
        assert metadata["num_columns"] == 5
        assert metadata["compression"] == reader.metadata.row_group(0).column(0).compression
        assert "file_path" in metadata
        assert "created_by" in metadata

    def test_get_metadata_includes_physical_columns_for_nested_schema(self, tmp_path):
        """Test metadata includes physical column count when different from logical count."""
        file_path = tmp_path / "nested.parquet"
        table = pa.table(
            {
                "id": [1, 2, 3],
                "meta": [{"x": 1, "y": "a"}, {"x": 2, "y": "b"}, {"x": 3, "y": "c"}],
            }
        )
        pq.write_table(table, file_path)

        reader = ParquetReader(str(file_path))
        metadata = reader.get_metadata_dict()

        assert metadata["num_columns"] == 2
        assert metadata["num_physical_columns"] > metadata["num_columns"]

    def test_get_schema(self, sample_parquet_file):
        """Test schema retrieval."""
        reader = ParquetReader(str(sample_parquet_file))
        schema_info = reader.get_schema_info()

        assert len(schema_info) == 5

        # Check first column
        assert schema_info[0]["name"] == "id"
        assert "int" in schema_info[0]["type"].lower()

    def test_num_rows(self, sample_parquet_file):
        """Test row count."""
        reader = ParquetReader(str(sample_parquet_file))
        assert reader.num_rows == 5

    def test_num_columns(self, sample_parquet_file):
        """Test column count."""
        reader = ParquetReader(str(sample_parquet_file))
        assert reader.num_columns == 5

    def test_read_head(self, sample_parquet_file):
        """Test reading first N rows."""
        reader = ParquetReader(str(sample_parquet_file))

        # Read first 3 rows
        table = reader.read_head(3)
        assert len(table) == 3

        # Read more than available
        table = reader.read_head(10)
        assert len(table) == 5

    def test_read_head_edge_cases(self, sample_parquet_file):
        """Test read_head with edge cases."""
        reader = ParquetReader(str(sample_parquet_file))

        # Test n=0 returns empty table with correct schema
        table = reader.read_head(0)
        assert len(table) == 0
        assert table.num_columns == reader.num_columns
        assert table.column_names == reader.schema.names
        assert table.schema == reader.schema

        # Test negative n raises ValueError
        with pytest.raises(ValueError, match="must be non-negative"):
            reader.read_head(-1)

    def test_read_head_with_columns(self, sample_parquet_file):
        """Test read_head returns only selected columns."""
        reader = ParquetReader(str(sample_parquet_file))
        table = reader.read_head(3, columns=["id", "name"])
        assert len(table) == 3
        assert table.column_names == ["id", "name"]

    def test_read_head_rejects_duplicated_column_name(self, tmp_path):
        """Selecting a repeated name explains the ambiguity instead of saying it is missing."""
        csv_file = tmp_path / "dup.csv"
        csv_file.write_text("id,id,name\n1,2,alice\n", encoding="utf-8")
        reader = MultiFormatReader(str(csv_file))

        with pytest.raises(ValueError, match="duplicated"):
            reader.read_head(5, columns=["id"])
        assert reader.read_head(5, columns=["name"]).column("name").to_pylist() == ["alice"]

    def test_read_head_with_columns_invalid(self, sample_parquet_file):
        """Test read_head raises on invalid column names."""
        reader = ParquetReader(str(sample_parquet_file))
        with pytest.raises(ValueError, match="not found in schema"):
            reader.read_head(3, columns=["id", "nonexistent"])

    def test_read_head_with_columns_optimized_path(self, tmp_path):
        """Test column pruning works with optimized row-group path."""
        file_path = tmp_path / "multi_rg.parquet"
        table = pa.table(
            {
                "id": list(range(40)),
                "value": [f"v{i}" for i in range(40)],
                "extra": [float(i) for i in range(40)],
            }
        )
        pq.write_table(table, file_path, row_group_size=5)
        reader = ParquetReader(str(file_path))
        result = reader.read_head(2, columns=["id"])
        assert result.column_names == ["id"]
        assert result["id"].to_pylist() == [0, 1]

    def test_read_head_with_columns_empty(self, sample_parquet_file):
        """Test read_head with empty columns list raises ValueError."""
        reader = ParquetReader(str(sample_parquet_file))
        with pytest.raises(ValueError, match="cannot be empty"):
            reader.read_head(3, columns=[])

    def test_read_head_optimized_path_with_multiple_row_groups(self, tmp_path):
        """Test read_head optimized path reads only needed row groups."""
        file_path = tmp_path / "multi_rg.parquet"
        table = pa.table({"id": list(range(40)), "value": [f"v{i}" for i in range(40)]})
        pq.write_table(table, file_path, row_group_size=5)

        reader = ParquetReader(str(file_path))
        assert reader.num_row_groups > 1

        result = reader.read_head(2)
        assert result["id"].to_pylist() == [0, 1]

    def test_read_head_stops_inside_a_single_large_row_group(self, tmp_path, monkeypatch):
        """head of a large single row group should not read the whole group."""
        file_path = tmp_path / "one_group.parquet"
        table = pa.table({"id": list(range(10_000)), "value": [f"v{i}" for i in range(10_000)]})
        pq.write_table(table, file_path)

        reader = ParquetReader(str(file_path))
        assert reader.num_row_groups == 1

        def fail_read(*args, **kwargs):
            raise AssertionError("head should stop before reading the whole row group")

        monkeypatch.setattr(reader._parquet_file, "read", fail_read)
        result = reader.read_head(5, columns=["id"])
        assert result.column_names == ["id"]
        assert result["id"].to_pylist() == [0, 1, 2, 3, 4]

    def test_read_head_does_not_pull_a_fixed_8192_row_batch(self, tmp_path, monkeypatch):
        """head(5) should request 5 rows, including across tiny row groups."""
        file_path = tmp_path / "tiny_groups.parquet"
        pq.write_table(pa.table({"id": list(range(20_000))}), file_path, row_group_size=10)
        reader = ParquetReader(str(file_path))
        pulled = {"rows": 0, "batch_size": None}
        original = reader._parquet_file.iter_batches

        def counting_batches(*args, **kwargs):
            pulled["batch_size"] = kwargs.get("batch_size")
            for batch in original(*args, **kwargs):
                pulled["rows"] += len(batch)
                yield batch

        monkeypatch.setattr(reader._parquet_file, "iter_batches", counting_batches)
        result = reader.read_head(5)
        assert result["id"].to_pylist() == [0, 1, 2, 3, 4]
        assert pulled["batch_size"] == 5
        assert pulled["rows"] == 5

    def test_read_tail(self, sample_parquet_file):
        """Test reading last N rows."""
        reader = ParquetReader(str(sample_parquet_file))

        # Read last 2 rows
        table = reader.read_tail(2)
        assert len(table) == 2

        # Verify it's the last rows (using PyArrow's idiomatic to_pylist method)
        id_values = table["id"].to_pylist()
        assert id_values[0] == 4
        assert id_values[1] == 5

    def test_read_tail_edge_cases(self, sample_parquet_file):
        """Test read_tail with edge cases."""
        reader = ParquetReader(str(sample_parquet_file))

        # Test n=0 returns empty table with correct schema
        table = reader.read_tail(0)
        assert len(table) == 0
        assert table.num_columns == reader.num_columns
        assert table.column_names == reader.schema.names
        assert table.schema == reader.schema

        # Test negative n raises ValueError
        with pytest.raises(ValueError, match="must be non-negative"):
            reader.read_tail(-5)

    def test_read_tail_optimized_path_with_multiple_row_groups(self, tmp_path):
        """Test read_tail optimized path keeps output order correct."""
        file_path = tmp_path / "multi_rg_tail.parquet"
        table = pa.table({"id": list(range(40)), "value": [f"v{i}" for i in range(40)]})
        pq.write_table(table, file_path, row_group_size=5)

        reader = ParquetReader(str(file_path))
        assert reader.num_row_groups > 1

        result = reader.read_tail(3)
        assert result["id"].to_pylist() == [37, 38, 39]

    def test_read_tail_with_columns(self, sample_parquet_file):
        """Test read_tail returns only selected columns."""
        reader = ParquetReader(str(sample_parquet_file))
        table = reader.read_tail(2, columns=["id", "city"])
        assert len(table) == 2
        assert table.column_names == ["id", "city"]
        assert table["id"].to_pylist() == [4, 5]

    def test_read_tail_with_columns_invalid(self, sample_parquet_file):
        """Test read_tail raises on invalid column names."""
        reader = ParquetReader(str(sample_parquet_file))
        with pytest.raises(ValueError, match="not found in schema"):
            reader.read_tail(2, columns=["bad_col"])

    def test_read_tail_with_columns_optimized_path(self, tmp_path):
        """Test column pruning works with optimized row-group tail path."""
        file_path = tmp_path / "multi_rg_tail.parquet"
        table = pa.table(
            {
                "id": list(range(40)),
                "value": [f"v{i}" for i in range(40)],
                "extra": [float(i) for i in range(40)],
            }
        )
        pq.write_table(table, file_path, row_group_size=5)
        reader = ParquetReader(str(file_path))
        result = reader.read_tail(3, columns=["id", "value"])
        assert result.column_names == ["id", "value"]
        assert result["id"].to_pylist() == [37, 38, 39]

    def test_read_columns(self, sample_parquet_file):
        """Test reading specific columns."""
        reader = ParquetReader(str(sample_parquet_file))

        # Read specific columns
        table = reader.read_columns(columns=["id", "name"])
        assert table.num_columns == 2
        assert "id" in table.column_names
        assert "name" in table.column_names

    def test_split_with_file_count(self, sample_parquet_file, tmp_path):
        """Test splitting file by file count."""
        reader = ParquetReader(str(sample_parquet_file))

        # Split into 2 files
        output_pattern = str(tmp_path / "split-%03d.parquet")
        output_files = reader.split_file(output_pattern=output_pattern, file_count=2)

        assert len(output_files) == 2

        # Verify all files exist
        for file_path in output_files:
            assert file_path.exists()

        # Verify total rows match
        total_rows = sum(ParquetReader(str(f)).num_rows for f in output_files)
        assert total_rows == reader.num_rows

        # Verify schema consistency
        for file_path in output_files:
            split_reader = ParquetReader(str(file_path))
            assert split_reader.num_columns == reader.num_columns

    def test_split_with_record_count(self, sample_parquet_file, tmp_path):
        """Test splitting file by record count."""
        reader = ParquetReader(str(sample_parquet_file))

        # Split with 2 records per file (should create 3 files: 2+2+1)
        output_pattern = str(tmp_path / "split-%03d.parquet")
        output_files = reader.split_file(output_pattern=output_pattern, record_count=2)

        assert len(output_files) == 3  # 5 rows / 2 = 3 files

        # Verify row counts
        row_counts = [ParquetReader(str(f)).num_rows for f in output_files]
        assert row_counts == [2, 2, 1]  # First two files have 2 rows, last has 1

    def test_split_parameter_validation(self, sample_parquet_file, tmp_path):
        """Test parameter validation for split."""
        reader = ParquetReader(str(sample_parquet_file))
        output_pattern = str(tmp_path / "split-%03d.parquet")

        # Test: both parameters None
        with pytest.raises(ValueError, match="Either file_count or record_count must be specified"):
            reader.split_file(output_pattern=output_pattern)

        # Test: both parameters provided
        with pytest.raises(ValueError, match="mutually exclusive"):
            reader.split_file(output_pattern=output_pattern, file_count=2, record_count=100)

        # Test: negative file_count
        with pytest.raises(ValueError, match="must be positive"):
            reader.split_file(output_pattern=output_pattern, file_count=-1)

        # Test: negative record_count
        with pytest.raises(ValueError, match="must be positive"):
            reader.split_file(output_pattern=output_pattern, record_count=-1)

    def test_split_rejects_file_count_larger_than_total_rows(self, sample_parquet_file, tmp_path):
        """Test split by file count rejects creating guaranteed empty output files."""
        reader = ParquetReader(str(sample_parquet_file))
        output_pattern = str(tmp_path / "split-%03d.parquet")

        with pytest.raises(ValueError, match="cannot exceed total rows"):
            reader.split_file(output_pattern=output_pattern, file_count=reader.num_rows + 1)

    def test_split_invalid_pattern(self, sample_parquet_file, tmp_path):
        """Test split with invalid output pattern."""
        reader = ParquetReader(str(sample_parquet_file))

        # Invalid format string (missing format specifier)
        with pytest.raises(ValueError, match="Invalid output pattern"):
            reader.split_file(output_pattern="no-format-specifier.parquet", file_count=2)

    def test_split_file_exists_error(self, sample_parquet_file, tmp_path):
        """Test split fails when output file already exists."""
        reader = ParquetReader(str(sample_parquet_file))

        # Create a file that would conflict
        existing_file = tmp_path / "split-000.parquet"
        existing_file.touch()

        output_pattern = str(tmp_path / "split-%03d.parquet")

        with pytest.raises(FileExistsError, match="already exists"):
            reader.split_file(output_pattern=output_pattern, file_count=2)

    def test_split_creates_subdirectories(self, sample_parquet_file, tmp_path):
        """Test split creates subdirectories if needed."""
        reader = ParquetReader(str(sample_parquet_file))

        # Output pattern with subdirectory
        output_pattern = str(tmp_path / "output" / "split-%03d.parquet")
        output_files = reader.split_file(output_pattern=output_pattern, file_count=2)

        # Verify subdirectory was created
        assert (tmp_path / "output").exists()
        assert (tmp_path / "output").is_dir()

        # Verify files exist in subdirectory
        for file_path in output_files:
            assert file_path.exists()
            assert file_path.parent == tmp_path / "output"

    def test_split_cleans_up_outputs_on_write_error(
        self, sample_parquet_file, tmp_path, monkeypatch
    ):
        """Test split removes created outputs if writing fails partway through."""
        reader = ParquetReader(str(sample_parquet_file))
        output_pattern = str(tmp_path / "split-%03d.parquet")

        class FailingWriter:
            opened = 0

            def __init__(self, where, schema, compression=None):
                del schema, compression
                self.path = Path(where)
                self.path.touch()
                FailingWriter.opened += 1
                self.index = FailingWriter.opened

            def write_batch(self, batch):
                del batch
                if self.index == 2:
                    raise OSError("simulated write failure")

            def close(self):
                return None

        monkeypatch.setattr("parq.formats._chunk_writers.pq.ParquetWriter", FailingWriter)

        with pytest.raises(OSError, match="simulated write failure"):
            reader.split_file(output_pattern=output_pattern, file_count=2)

        assert not (tmp_path / "split-000.parquet").exists()
        assert not (tmp_path / "split-001.parquet").exists()
        assert list(tmp_path.glob(".*")) == []


class TestMultiFormatReader:
    """Test MultiFormatReader behavior for non-parquet inputs."""

    def test_reader_initialization_csv(self, sample_csv_file):
        reader = MultiFormatReader(str(sample_csv_file))
        assert reader.file_path == sample_csv_file
        assert reader.input_format == "csv"
        assert reader.num_rows == 5
        assert reader.num_columns == 5

    def test_reader_initialization_xlsx(self, sample_xlsx_file):
        reader = MultiFormatReader(str(sample_xlsx_file))
        assert reader.input_format == "xlsx"
        assert reader.num_rows == 5

    def test_reader_initialization_csv_is_lazy(self, sample_csv_file, monkeypatch):
        """CSV reader should not materialize the full table during initialization."""

        def fail_read_csv(*args, **kwargs):
            del args, kwargs
            raise AssertionError("csv initialized eagerly")

        monkeypatch.setattr("parq.formats._csv.pacsv.read_csv", fail_read_csv)

        reader = MultiFormatReader(str(sample_csv_file))
        assert reader.file_path == sample_csv_file
        assert reader.input_format == "csv"

    def test_reader_initialization_xlsx_is_lazy(self, sample_xlsx_file, monkeypatch):
        """XLSX reader should not materialize the full table during initialization."""

        def fail_scan_xlsx_structure(*args, **kwargs):
            del args, kwargs
            raise AssertionError("xlsx initialized eagerly")

        monkeypatch.setattr("parq.reader._scan_xlsx_structure", fail_scan_xlsx_structure)

        reader = MultiFormatReader(str(sample_xlsx_file))
        assert reader.file_path == sample_xlsx_file
        assert reader.input_format == "xlsx"

    def test_xlsx_head_does_not_trigger_row_count_scan(self, sample_xlsx_file, monkeypatch):
        """XLSX head should not count the entire sheet before returning a preview."""

        def fail_count_rows(*args, **kwargs):
            del args, kwargs
            raise AssertionError("xlsx head triggered row counting")

        monkeypatch.setattr("parq.reader._count_xlsx_rows", fail_count_rows)

        reader = MultiFormatReader(str(sample_xlsx_file))
        table = reader.read_head(2)

        assert table["id"].to_pylist() == [1, 2]

    def test_xlsx_count_uses_dedicated_row_counter(self, tmp_path, monkeypatch):
        """Large XLSX counts should come from the dedicated row-count path."""
        openpyxl = pytest.importorskip("openpyxl")
        file_path = tmp_path / "large.xlsx"
        workbook = openpyxl.Workbook()
        worksheet = workbook.active
        worksheet.append(["id", "name"])
        for i in range(1005):
            worksheet.append([i + 1, f"name-{i + 1}"])
        workbook.save(file_path)
        workbook.close()

        calls = {"count": 0}
        original_count_rows = __import__(
            "parq.reader", fromlist=["_count_xlsx_rows"]
        )._count_xlsx_rows

        def wrapped_count_rows(*args, **kwargs):
            calls["count"] += 1
            return original_count_rows(*args, **kwargs)

        monkeypatch.setattr("parq.reader._count_xlsx_rows", wrapped_count_rows)

        reader = MultiFormatReader(str(file_path))
        assert reader.num_rows == 1005
        assert calls["count"] == 1

    def test_xlsx_schema_inference_samples_first_rows_only(self, tmp_path):
        """Large XLSX schema inference should rely on sampling instead of full-sheet scans."""
        openpyxl = pytest.importorskip("openpyxl")
        file_path = tmp_path / "late-widen.xlsx"
        workbook = openpyxl.Workbook()
        worksheet = workbook.active
        worksheet.append(["value"])
        for i in range(1000):
            worksheet.append([i])
        worksheet.append(["text-after-1000"])
        workbook.save(file_path)
        workbook.close()

        reader = MultiFormatReader(str(file_path))

        assert str(reader.schema.field("value").type) == "int64"

    def test_unsupported_extension(self, tmp_path):
        unsupported = tmp_path / "data.json"
        unsupported.write_text('{"a": 1}', encoding="utf-8")
        with pytest.raises(ValueError, match="Unsupported file format"):
            MultiFormatReader(str(unsupported))

    def test_read_head_with_columns_csv(self, sample_csv_file):
        reader = MultiFormatReader(str(sample_csv_file))
        table = reader.read_head(2, columns=["id", "name"])
        assert len(table) == 2
        assert table.column_names == ["id", "name"]

    def test_csv_count_uses_streaming_reader(self, sample_csv_file, monkeypatch):
        """CSV row counting should work without falling back to full-table read_csv."""
        open_csv_calls = {"count": 0}
        original_open_csv = pacsv.open_csv

        def wrapped_open_csv(*args, **kwargs):
            open_csv_calls["count"] += 1
            return original_open_csv(*args, **kwargs)

        def fail_read_csv(*args, **kwargs):
            del args, kwargs
            raise AssertionError("csv count used read_csv")

        monkeypatch.setattr("parq.formats._csv.pacsv.open_csv", wrapped_open_csv)
        monkeypatch.setattr("parq.formats._csv.pacsv.read_csv", fail_read_csv)

        reader = MultiFormatReader(str(sample_csv_file))
        assert reader.num_rows == 5
        assert open_csv_calls["count"] >= 1

    def test_xlsx_tail_uses_row_iteration(self, sample_xlsx_file, monkeypatch):
        """XLSX tail should work without going through full-table materialization."""

        def fail_read_columns(self, columns=None):
            del self, columns
            raise AssertionError("xlsx tail fell back to read_columns")

        monkeypatch.setattr(MultiFormatReader, "read_columns", fail_read_columns)

        reader = MultiFormatReader(str(sample_xlsx_file))
        table = reader.read_tail(2, columns=["id", "city"])
        assert table.column_names == ["id", "city"]
        assert table["id"].to_pylist() == [4, 5]
        assert table["city"].to_pylist() == ["Tokyo", "Sydney"]

    @pytest.mark.parametrize("fixture_name", ["sample_csv_file", "sample_xlsx_file"])
    def test_zero_row_preview_preserves_selected_schema(self, fixture_name, request):
        """Zero-row previews should keep selected columns and empty schema shape."""
        input_file = request.getfixturevalue(fixture_name)
        reader = MultiFormatReader(str(input_file))

        head_table = reader.read_head(0, columns=["id", "name"])
        tail_table = reader.read_tail(0, columns=["id", "name"])

        assert head_table.column_names == ["id", "name"]
        assert tail_table.column_names == ["id", "name"]
        assert head_table.num_rows == 0
        assert tail_table.num_rows == 0

    def test_split_csv_to_parquet(self, sample_csv_file, tmp_path):
        reader = MultiFormatReader(str(sample_csv_file))
        output_pattern = str(tmp_path / "split-%02d.parquet")
        output_files = reader.split_file(output_pattern=output_pattern, record_count=2)
        assert len(output_files) == 3
        row_counts = [ParquetReader(str(p)).num_rows for p in output_files]
        assert row_counts == [2, 2, 1]

    def test_fast_metadata_for_csv_does_not_trigger_row_count_scan(
        self, sample_csv_file, monkeypatch
    ):
        """Fast CSV metadata should reuse schema discovery without counting rows."""
        seen = {"include_row_count": []}
        original = __import__("parq.reader", fromlist=["_scan_csv_metadata"])._scan_csv_metadata

        def wrapped_scan(*args, **kwargs):
            seen["include_row_count"].append(kwargs.get("include_row_count", False))
            return original(*args, **kwargs)

        monkeypatch.setattr("parq.reader._scan_csv_metadata", wrapped_scan)

        reader = MultiFormatReader(str(sample_csv_file))
        metadata = reader.get_metadata_dict(fast=True)

        assert metadata["input_format"] == "csv"
        assert "num_rows" not in metadata
        assert True in seen["include_row_count"] or False in seen["include_row_count"]
        assert True not in seen["include_row_count"]

    def test_fast_metadata_for_xlsx_does_not_trigger_row_count_scan(
        self, sample_xlsx_file, monkeypatch
    ):
        """Fast XLSX metadata should avoid dedicated row counting."""

        def fail_count_rows(*args, **kwargs):
            del args, kwargs
            raise AssertionError("fast metadata triggered xlsx row counting")

        monkeypatch.setattr("parq.reader._count_xlsx_rows", fail_count_rows)

        reader = MultiFormatReader(str(sample_xlsx_file))
        metadata = reader.get_metadata_dict(fast=True)

        assert metadata["input_format"] == "xlsx"
        assert "num_rows" not in metadata

    @pytest.mark.parametrize("suffix", [".parquet", ".csv", ".xlsx"])
    def test_split_xlsx_to_supported_outputs(self, sample_xlsx_file, tmp_path, suffix):
        pytest.importorskip("openpyxl")
        reader = MultiFormatReader(str(sample_xlsx_file))
        output_pattern = str(tmp_path / f"split-%02d{suffix}")
        output_files = reader.split_file(output_pattern=output_pattern, record_count=2)
        assert len(output_files) == 3

        if suffix == ".parquet":
            row_counts = [ParquetReader(str(p)).num_rows for p in output_files]
        elif suffix == ".csv":
            row_counts = [pacsv.read_csv(p).num_rows for p in output_files]
        else:
            row_counts = [MultiFormatReader(str(p)).num_rows for p in output_files]

        assert row_counts == [2, 2, 1]

    def test_split_parquet_to_csv_writes_csv_content(self, sample_parquet_file, tmp_path):
        reader = MultiFormatReader(str(sample_parquet_file))
        output_pattern = str(tmp_path / "split-%02d.csv")
        output_files = reader.split_file(output_pattern=output_pattern, record_count=2)
        assert len(output_files) == 3
        row_counts = [pacsv.read_csv(p).num_rows for p in output_files]
        assert row_counts == [2, 2, 1]

    def test_split_csv_record_count_avoids_precount(self, sample_csv_file, tmp_path, monkeypatch):
        """record_count splits should stream CSV once without an upfront num_rows scan."""
        original = __import__("parq.reader", fromlist=["_scan_csv_metadata"])._scan_csv_metadata

        def wrapped_scan(*args, **kwargs):
            if kwargs.get("include_row_count"):
                raise AssertionError("record_count split performed a CSV pre-count")
            return original(*args, **kwargs)

        monkeypatch.setattr("parq.reader._scan_csv_metadata", wrapped_scan)

        reader = MultiFormatReader(str(sample_csv_file))
        output_pattern = str(tmp_path / "split-%02d.parquet")
        output_files = reader.split_file(output_pattern=output_pattern, record_count=2)

        assert len(output_files) == 3

    def test_split_parquet_to_csv_does_not_materialize_full_table(
        self, sample_parquet_file, tmp_path, monkeypatch
    ):
        """Parquet -> CSV split should stream batches instead of read_columns()."""

        def fail_read_columns(self, columns=None):
            del self, columns
            raise AssertionError("read_columns should not be used for parquet->csv split")

        monkeypatch.setattr(ParquetReader, "read_columns", fail_read_columns)

        reader = MultiFormatReader(str(sample_parquet_file))
        output_pattern = str(tmp_path / "split-%02d.csv")
        output_files = reader.split_file(output_pattern=output_pattern, record_count=2)
        assert len(output_files) == 3
        row_counts = [pacsv.read_csv(p).num_rows for p in output_files]
        assert row_counts == [2, 2, 1]

    def test_split_parquet_to_xlsx_does_not_materialize_full_table(
        self, sample_parquet_file, tmp_path, monkeypatch
    ):
        """Parquet -> XLSX split should stream batches instead of read_columns()."""
        pytest.importorskip("openpyxl")

        def fail_read_columns(self, columns=None):
            del self, columns
            raise AssertionError("read_columns should not be used for parquet->xlsx split")

        monkeypatch.setattr(ParquetReader, "read_columns", fail_read_columns)

        reader = MultiFormatReader(str(sample_parquet_file))
        output_pattern = str(tmp_path / "split-%02d.xlsx")
        output_files = reader.split_file(output_pattern=output_pattern, record_count=2)
        assert len(output_files) == 3

    def test_split_csv_with_file_count_has_no_empty_output(self, sample_csv_file, tmp_path):
        reader = MultiFormatReader(str(sample_csv_file))
        output_pattern = str(tmp_path / "split-%02d.csv")
        output_files = reader.split_file(output_pattern=output_pattern, file_count=4)
        assert len(output_files) == 4
        row_counts = [pacsv.read_csv(p).num_rows for p in output_files]
        assert row_counts == [2, 1, 1, 1]

    def test_split_parquet_with_file_count_creates_all_outputs(self, sample_parquet_file, tmp_path):
        """Test parquet input honors exact file_count without returning missing paths."""
        reader = MultiFormatReader(str(sample_parquet_file))
        output_pattern = str(tmp_path / "split-%02d.parquet")
        output_files = reader.split_file(output_pattern=output_pattern, file_count=4)

        assert len(output_files) == 4
        assert all(p.exists() for p in output_files)
        row_counts = [ParquetReader(str(p)).num_rows for p in output_files]
        assert row_counts == [2, 1, 1, 1]

    def test_split_non_parquet_cleans_created_file_on_write_error(
        self, sample_csv_file, tmp_path, monkeypatch
    ):
        """Test non-parquet split cleanup also removes partially-created failed output file."""
        import parq.formats._chunk_writers as chunk_writers_mod

        class FailingWriter:
            def __init__(self, output_path):
                self.output_path = Path(output_path)
                self.output_path.parent.mkdir(parents=True, exist_ok=True)
                self.output_path.touch()

            def write_batch(self, batch):
                del batch
                raise OSError("simulated non-parquet write failure")

            def close(self):
                return None

        def failing_open_writer(output_path, schema, compression=None):
            del schema, compression
            return FailingWriter(output_path)

        monkeypatch.setattr(chunk_writers_mod, "_open_chunk_writer", failing_open_writer)

        reader = MultiFormatReader(str(sample_csv_file))
        output_pattern = str(tmp_path / "split-%02d.csv")

        with pytest.raises(OSError, match="simulated non-parquet write failure"):
            reader.split_file(output_pattern=output_pattern, record_count=2)

        assert not (tmp_path / "split-00.csv").exists()
        assert list(tmp_path.glob(".*")) == []

    def test_split_force_keeps_existing_outputs_when_write_fails(
        self, tmp_path, monkeypatch
    ):
        """A failed --force split must not delete outputs that were already there."""
        import parq.formats._chunk_writers as chunk_writers_mod

        source = tmp_path / "source.parquet"
        pq.write_table(pa.table({"id": [1, 2, 3, 4]}), source)
        first = tmp_path / "split-000.parquet"
        second = tmp_path / "split-001.parquet"
        pq.write_table(pa.table({"id": [7]}), first)
        pq.write_table(pa.table({"id": [8]}), second)

        class FailingWriter:
            opened = 0

            def __init__(self, where, schema, compression=None):
                del schema, compression
                self.path = Path(where)
                FailingWriter.opened += 1
                self.index = FailingWriter.opened

            def write_batch(self, batch):
                del batch
                if self.index == 2:
                    raise OSError("simulated write failure")

            def close(self):
                return None

        monkeypatch.setattr(chunk_writers_mod.pq, "ParquetWriter", FailingWriter)
        reader = ParquetReader(str(source))

        with pytest.raises(OSError, match="simulated write failure"):
            reader.split_file(
                output_pattern=str(tmp_path / "split-%03d.parquet"),
                file_count=2,
                force=True,
            )

        assert pq.read_table(first).column("id").to_pylist() == [7]
        assert pq.read_table(second).column("id").to_pylist() == [8]
        assert list(tmp_path.glob(".*")) == []

    def test_split_record_count_force_keeps_existing_output_when_write_fails(
        self, tmp_path, monkeypatch
    ):
        """Streaming --force split must not unlink an existing part before the write succeeds."""
        import parq.formats._chunk_writers as chunk_writers_mod

        source = tmp_path / "source.csv"
        pacsv.write_csv(pa.table({"id": [1, 2, 3, 4]}), source)
        existing = tmp_path / "split-00.csv"
        existing.write_text("keep\n", encoding="utf-8")

        class FailingWriter:
            def __init__(self, output_path, schema, delimiter=","):
                del schema, delimiter
                self.output_path = Path(output_path)

            def write_batch(self, batch):
                del batch
                raise OSError("simulated write failure")

            def close(self):
                return None

        monkeypatch.setattr(chunk_writers_mod, "_CsvChunkWriter", FailingWriter)
        reader = MultiFormatReader(str(source))

        with pytest.raises(OSError, match="simulated write failure"):
            reader.split_file(
                output_pattern=str(tmp_path / "split-%02d.csv"),
                record_count=2,
                force=True,
            )

        assert existing.read_text(encoding="utf-8") == "keep\n"
        assert list(tmp_path.glob(".*")) == []

    def test_diff_treats_nan_as_equal(self, tmp_path):
        """NaN cells and NaN keys match, and duplicate NaN keys are rejected."""
        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        pq.write_table(
            pa.table({"id": [1.0, float("nan")], "value": [float("nan"), 1.0]}),
            left,
        )
        pq.write_table(
            pa.table({"id": [1.0, float("nan")], "value": [float("nan"), 2.0]}),
            right,
        )

        result = diff_files(left, right, ["id"])

        assert result["changed_count"] == 1
        assert result["only_left_count"] == 0
        assert result["only_right_count"] == 0
        assert math.isnan(result["changed_rows"][0]["key"])
        assert result["changed_rows"][0]["left"] == {"value": 1.0}
        assert result["changed_rows"][0]["right"] == {"value": 2.0}

    def test_diff_rejects_duplicate_nan_keys(self, tmp_path):
        """NaN does not compare equal to itself in Python, but it is one key."""
        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        pq.write_table(pa.table({"id": [float("nan"), float("nan")], "value": [1.0, 2.0]}), left)
        pq.write_table(pa.table({"id": [float("nan")], "value": [1.0]}), right)

        with pytest.raises(ValueError, match="Duplicate key"):
            diff_files(left, right, ["id"])

    def test_diff_reports_null_keys_beside_other_keys(self, tmp_path):
        """Null keys sort with numbers and strings instead of raising TypeError."""
        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        pq.write_table(pa.table({"id": [10, None, 2], "value": ["a", "b", "c"]}), left)
        pq.write_table(pa.table({"id": [0], "value": ["z"]}), right)

        result = diff_files(left, right, ["id"])

        assert [row["key"] for row in result["only_left"]] == [None, 2, 10]

        pq.write_table(pa.table({"id": ["b", None, "a"], "value": [1, 2, 3]}), left)
        pq.write_table(pa.table({"id": ["a"], "value": [3]}), right)
        result = diff_files(left, right, ["id"])
        assert [row["key"] for row in result["only_left"]] == [None, "b"]

    def test_diff_sorts_composite_keys_when_one_part_is_null(self, tmp_path):
        """A tied prefix must not compare the remaining null with a string."""
        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        pq.write_table(
            pa.table({"id": [1, 1], "part": [None, "b"], "value": ["x", "y"]}),
            left,
        )
        pq.write_table(pa.table({"id": [1], "part": ["a"], "value": ["z"]}), right)

        result = diff_files(left, right, ["id", "part"])

        assert result["only_left"] == [{"key": (1, None)}, {"key": (1, "b")}]

    def test_diff_rejects_list_keys(self, tmp_path):
        """A list column is not a key, and the error names that column."""
        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        pq.write_table(pa.table({"id": [[1], [2]], "value": ["a", "b"]}), left)
        pq.write_table(pa.table({"id": [[1]], "value": ["a"]}), right)

        with pytest.raises(ValueError, match="Key column 'id' contains a list"):
            diff_files(left, right, ["id"])

        struct_type = pa.struct([("a", pa.int64())])
        pq.write_table(
            pa.table({"id": pa.array([{"a": 1}], type=struct_type), "value": ["a"]}),
            left,
        )
        pq.write_table(
            pa.table({"id": pa.array([{"a": 1}], type=struct_type), "value": ["a"]}),
            right,
        )
        with pytest.raises(ValueError, match="Key column 'id' contains a struct"):
            diff_files(left, right, ["id"])

    def test_decimal_nan_keys_match_and_sort(self):
        """Decimal NaN matches itself, and nulls stay ahead of numeric order."""
        from decimal import Decimal

        from parq.reader import _row_key_at, _sorted_diff_keys

        quiet = _row_key_at((Decimal("NaN"),), [0], ["id"])
        signaling = _row_key_at((Decimal("sNaN"),), [0], ["id"])
        assert quiet == signaling
        ordered = _sorted_diff_keys(
            [(Decimal("10"),), quiet, (None,), (Decimal("2"),)]
        )
        assert ordered == [(None,), quiet, (Decimal("2"),), (Decimal("10"),)]

    def test_limited_key_sample_matches_the_full_sort(self):
        """A limited sample is the head of the full sort, not an unsorted slice."""
        from parq.reader import _sorted_diff_keys

        keys = [(3,), (None,), (1,), (2,), (10,), (-1,)]
        full = _sorted_diff_keys(keys)
        assert _sorted_diff_keys(keys, limit=3) == full[:3]
        assert _sorted_diff_keys(keys, limit=100) == full
        assert _sorted_diff_keys(keys, limit=0) == []

    def test_diff_and_merge_close_parquet_readers(self, tmp_path, monkeypatch):
        """Parquet handles are released even when the operation succeeds."""
        from parq.reader import merge_files

        closed: list[str] = []
        original_close = MultiFormatReader.close

        def spy(self):
            closed.append(self.file_path.name)
            original_close(self)

        monkeypatch.setattr(MultiFormatReader, "close", spy)

        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        merged = tmp_path / "merged.parquet"
        pq.write_table(pa.table({"id": [1], "value": [float("nan")]}), left)
        pq.write_table(pa.table({"id": [1], "value": [float("nan")]}), right)

        diff_files(left, right, ["id"])
        assert closed.count("left.parquet") == 1
        assert closed.count("right.parquet") == 1

        merge_files([left, right], merged)
        assert closed.count("left.parquet") == 2
        assert closed.count("right.parquet") == 2
        assert pq.read_table(merged).num_rows == 2

    def test_diff_rejects_duplicate_keys(self, tmp_path):
        """Keyed diff should fail fast when either side contains duplicate keys."""
        left = tmp_path / "left.csv"
        right = tmp_path / "right.csv"
        pacsv.write_csv(pa.table({"id": [1, 1], "value": ["a", "b"]}), left)
        pacsv.write_csv(pa.table({"id": [1], "value": ["a"]}), right)

        with pytest.raises(ValueError, match="Duplicate key"):
            diff_files(left, right, ["id"])

    def test_diff_duplicate_column_names_are_reported_clearly(self, tmp_path):
        """Repeated names are paired by position and are not described as missing."""
        left = tmp_path / "left.csv"
        right = tmp_path / "right.csv"
        left.write_text("id,id,name\n1,2,a\n", encoding="utf-8")
        right.write_text("id,id,name\n1,x,a\n", encoding="utf-8")

        with pytest.raises(ValueError, match="duplicated") as raised:
            diff_files(left, right, ["name"])
        assert "does not exist" not in str(raised.value)

        result = diff_files(left, right, ["name"], columns=["name"])

        assert result["changed_count"] == 0
        assert {
            "column": "id",
            "left_type": "int64",
            "right_type": "string",
            "occurrence": 1,
        } in result["schema_type_mismatches"]

    def test_diff_reports_schema_type_changes(self, tmp_path):
        """Schema diff should include same-name columns whose types changed."""
        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        pq.write_table(pa.table({"id": pa.array([1, 2], type=pa.int64())}), left)
        pq.write_table(pa.table({"id": pa.array(["1", "2"], type=pa.string())}), right)

        result = diff_files(left, right, ["id"])

        assert result["schema_type_mismatches"] == [
            {"column": "id", "left_type": "int64", "right_type": "string"}
        ]

    def test_diff_streams_batches_instead_of_materializing_full_tables(
        self, sample_csv_file, tmp_path, monkeypatch
    ):
        """Diff should not rely on read_columns() for full-table materialization."""
        other = tmp_path / "other.csv"
        pacsv.write_csv(
            pa.table(
                {
                    "id": [1, 2, 3, 6],
                    "name": ["Alice", "Bob", "Charlie", "Zed"],
                    "age": [25, 31, 35, 50],
                    "city": ["New York", "London", "Paris", "Berlin"],
                    "salary": [50000.0, 61000.0, 70000.0, 100000.0],
                }
            ),
            other,
        )

        def fail_read_columns(self, columns=None):
            del self, columns
            raise AssertionError("diff should stream batches instead of read_columns")

        monkeypatch.setattr(MultiFormatReader, "read_columns", fail_read_columns)

        result = diff_files(sample_csv_file, other, ["id"])

        assert result["only_left_count"] == 2
        assert result["only_right_count"] == 1
        assert result["changed_count"] == 1

    def test_diff_indexes_smaller_side_first(self, tmp_path, monkeypatch):
        """Diff should build its in-memory index from the smaller input side."""
        left = tmp_path / "left.csv"
        right = tmp_path / "right.csv"
        pacsv.write_csv(pa.table({"id": [1], "value": ["a"]}), left)
        pacsv.write_csv(pa.table({"id": [1, 2, 3], "value": ["a", "b", "c"]}), right)

        import parq.reader as reader_mod

        monkeypatch.setattr(reader_mod, "DIFF_ARROW_ROW_LIMIT", 0)
        calls = []
        original_build = reader_mod._build_diff_index

        def wrapped_build(reader, key_columns, selected_columns, comparable_columns, side_name):
            calls.append(side_name)
            return original_build(
                reader, key_columns, selected_columns, comparable_columns, side_name
            )

        monkeypatch.setattr(reader_mod, "_build_diff_index", wrapped_build)

        result = diff_files(left, right, ["id"])

        assert calls == ["left"]
        assert result["only_right_count"] == 2

    def test_diff_summary_only_returns_counts_without_samples(self, tmp_path):
        """Summary-only diff should keep counts but omit sampled rows and keys."""
        left = tmp_path / "left.csv"
        right = tmp_path / "right.csv"
        pacsv.write_csv(
            pa.table({"id": [1, 2], "value": ["a", "b"]}),
            left,
        )
        pacsv.write_csv(
            pa.table({"id": [2, 3], "value": ["c", "d"]}),
            right,
        )

        result = diff_files(left, right, ["id"], summary_only=True)

        assert result["only_left_count"] == 1
        assert result["only_right_count"] == 1
        assert result["changed_count"] == 1
        assert result["schema_only_left"] == []
        assert result["schema_only_right"] == []
        assert result["schema_type_mismatches"] == []
        assert result["only_left"] == []
        assert result["only_right"] == []
        assert result["changed_rows"] == []

    def test_diff_aligned_parquet_counts_nulls_and_counts_each_row_once(self, tmp_path, monkeypatch):
        import parq.reader as reader_mod

        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        pq.write_table(
            pa.table({"id": [1, 2, 3, 4], "value": ["a", None, "c", None], "n": [1, 2, 3, 4]}),
            left,
            row_group_size=2,
        )
        pq.write_table(
            pa.table({"id": [1, 2, 3, 4], "value": ["b", "b", None, None], "n": [0, 2, 3, 4]}),
            right,
            row_group_size=3,
        )
        expected = diff_files(left, right, ["id"], summary_only=True)
        monkeypatch.setattr(reader_mod, "DIFF_MEMORY_ROW_LIMIT", 2)

        def unexpected_spill(*args, **kwargs):
            pytest.fail("Aligned Parquet snapshots should stay in Arrow")

        monkeypatch.setattr(reader_mod, "_diff_rows_partitioned", unexpected_spill)
        actual = diff_files(left, right, ["id"], summary_only=True)
        assert actual == expected
        assert actual["changed_count"] == 3

    def test_diff_aligned_parquet_still_rejects_duplicate_keys(self, tmp_path, monkeypatch):
        import parq.reader as reader_mod

        path = tmp_path / "duplicates.parquet"
        pq.write_table(pa.table({"id": [1, 2, 2, 4], "value": [1, 2, 3, 4]}), path)
        monkeypatch.setattr(reader_mod, "DIFF_MEMORY_ROW_LIMIT", 2)
        with pytest.raises(ValueError, match="Duplicate key"):
            diff_files(path, path, ["id"], summary_only=True)

    def test_detailed_parquet_diff_reads_source_rows_once(self, tmp_path, monkeypatch):
        import parq.reader as reader_mod

        monkeypatch.setattr(reader_mod, "DIFF_ARROW_ROW_LIMIT", 0)
        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        ids = list(range(8))
        pq.write_table(pa.table({"id": ids, "value": ids}), left)
        pq.write_table(pa.table({"id": ids, "value": [*ids[:-1], 99]}), right)
        monkeypatch.setattr(reader_mod, "DIFF_MEMORY_ROW_LIMIT", 4)
        original = reader_mod._reader_batch_iterator
        source_rows = {left: 0, right: 0}

        def count_source_rows(reader, columns=None):
            for batch in original(reader, columns):
                if reader.file_path in source_rows:
                    source_rows[reader.file_path] += len(batch)
                yield batch

        monkeypatch.setattr(reader_mod, "_reader_batch_iterator", count_source_rows)
        result = diff_files(left, right, ["id"])

        assert source_rows == {left: 8, right: 8}
        assert result["changed_rows"] == [{"key": 7, "left": {"value": 7}, "right": {"value": 99}}]

    def test_diff_partition_matches_small_file_counts(self, tmp_path, monkeypatch):
        """Bucketed diff should keep the same counts as the in-memory path."""
        import parq.reader as reader_mod

        monkeypatch.setattr(reader_mod, "DIFF_ARROW_ROW_LIMIT", 0)
        left = tmp_path / "left.csv"
        right = tmp_path / "right.csv"
        pacsv.write_csv(
            pa.table({"id": [1, 2, 3, 4], "value": ["a", "b", "c", "d"]}),
            left,
        )
        pacsv.write_csv(
            pa.table({"id": [3, 4, 5], "value": ["c", "changed", "e"]}),
            right,
        )

        expected = diff_files(left, right, ["id"])
        monkeypatch.setattr(reader_mod, "DIFF_MEMORY_ROW_LIMIT", 2)
        actual = diff_files(left, right, ["id"])

        assert actual["only_left_count"] == expected["only_left_count"] == 2
        assert actual["only_right_count"] == expected["only_right_count"] == 1
        assert actual["changed_count"] == expected["changed_count"] == 1

    def test_diff_partition_samples_smallest_keys_across_buckets(self, tmp_path, monkeypatch):
        """Bucketed diff should report the smallest keys, not one bucket's sample.

        Each bucket samples its own smallest keys, so merging the parts without
        re-sorting would keep whichever bucket came first and drop the rest.
        """
        import parq.reader as reader_mod

        monkeypatch.setattr(reader_mod, "DIFF_ARROW_ROW_LIMIT", 0)
        left = tmp_path / "left.csv"
        right = tmp_path / "right.csv"
        pacsv.write_csv(
            pa.table({"id": list(range(20)), "value": ["x"] * 20}),
            left,
        )
        pacsv.write_csv(pa.table({"id": [0], "value": ["x"]}), right)

        expected = diff_files(left, right, ["id"], limit=3)
        monkeypatch.setattr(reader_mod, "DIFF_MEMORY_ROW_LIMIT", 2)
        actual = diff_files(left, right, ["id"], limit=3)

        # Key 0 exists on both sides, so the left-only keys start at 1.
        assert [row["key"] for row in expected["only_left"]] == [1, 2, 3]
        assert [row["key"] for row in actual["only_left"]] == [1, 2, 3]

    def test_diff_partition_rejects_duplicate_keys(self, tmp_path, monkeypatch):
        """Duplicate keys should still fail when diff spills into buckets."""
        import parq.reader as reader_mod

        monkeypatch.setattr(reader_mod, "DIFF_ARROW_ROW_LIMIT", 0)
        monkeypatch.setattr(reader_mod, "DIFF_MEMORY_ROW_LIMIT", 2)
        left = tmp_path / "left.csv"
        right = tmp_path / "right.csv"
        pacsv.write_csv(pa.table({"id": [1, 1, 2], "value": ["a", "b", "c"]}), left)
        pacsv.write_csv(pa.table({"id": [1, 2, 3], "value": ["a", "c", "d"]}), right)

        with pytest.raises(ValueError, match="Duplicate key"):
            diff_files(left, right, ["id"])

    def test_record_count_split_reports_unknown_progress_total(self, sample_csv_file, tmp_path):
        """Single-pass record splits should not pretend the total is already known."""
        seen = []

        def callback(current, total):
            seen.append((current, total))

        reader = MultiFormatReader(str(sample_csv_file))
        reader.split_file(
            output_pattern=str(tmp_path / "part-%02d.csv"),
            record_count=2,
            progress_callback=callback,
        )

        assert seen
        assert all(total == 0 for _, total in seen)
        assert seen[-1][0] == 5

    @pytest.mark.parametrize("delimiter", ["", "||", "é", "\x00"])
    def test_csv_read_and_write_reject_bad_delimiters(self, tmp_path, delimiter):
        """CSV parsing and CSV writing both reject an empty or multi-character delimiter."""
        from parq.formats._chunk_writers import _CsvChunkWriter

        source = tmp_path / "data.csv"
        source.write_text("id,name\n1,alice\n", encoding="utf-8")
        with pytest.raises(ValueError, match="single ASCII character"):
            MultiFormatReader(str(source), delimiter=delimiter).schema
        with pytest.raises(ValueError, match="single ASCII character"):
            _CsvChunkWriter(
                tmp_path / "out.csv",
                pa.schema([("id", pa.int64())]),
                delimiter=delimiter,
            )

    def test_stats_and_diff_reject_negative_limits(self, sample_parquet_file):
        """Negative limits are rejected before Python slicing drops the tail."""
        reader = MultiFormatReader(str(sample_parquet_file))
        with pytest.raises(ValueError, match="limit must be non-negative"):
            reader.get_stats(limit=-1)
        with pytest.raises(ValueError, match="top_n must be non-negative"):
            reader.get_stats(top_n=-1)
        with pytest.raises(ValueError, match="limit must be non-negative"):
            diff_files(sample_parquet_file, sample_parquet_file, ["id"], limit=-1)
        assert reader.get_stats(limit=0) == []

    def test_stats_min_max_mean_ignore_nan(self):
        """NaN is not a minimum, maximum, or part of the mean."""
        from parq.formats._common import _compute_stats_from_batches

        table = pa.table({"value": [1.0, float("nan"), 3.0, None]})
        stats = _compute_stats_from_batches(table.to_batches(), table.schema)

        assert stats[0]["min"] == 1.0
        assert stats[0]["max"] == 3.0
        assert stats[0]["mean"] == 2.0
        assert stats[0]["null_count"] == 1
        assert stats[0]["count"] == 3
        assert "_finite" not in stats[0]

    def test_stats_top_values_keep_late_frequent_values(self):
        """Top values should include a frequent item that appears after many rare ones."""
        from parq.formats._common import _compute_stats_from_batches

        labels = [f"rare-{index}" for index in range(10_001)]
        labels.extend(["frequent"] * 20)
        table = pa.table({"label": labels})
        rows = _compute_stats_from_batches(table.to_batches(max_chunksize=1000), table.schema, top_n=1)

        assert rows[0]["cardinality"] == 10_002
        assert rows[0]["top_values"] == [{"value": "frequent", "count": 20}]

    def test_stats_cardinality_does_not_treat_null_as_empty_string(self):
        """Nulls stay in null_count and do not collapse into the empty string."""
        from parq.formats._common import _compute_stats_from_batches

        table = pa.table({"label": pa.array(["a", None, "", "a"])})
        rows = _compute_stats_from_batches(table.to_batches(), table.schema)

        assert rows[0]["null_count"] == 1
        assert rows[0]["cardinality"] == 2
        assert {item["value"] for item in rows[0]["top_values"]} == {"a", ""}

    def test_convert_csv_to_tsv(self, sample_csv_file, tmp_path):
        """Conversion should write a tab-separated file for a .tsv destination."""
        output_path = tmp_path / "converted.tsv"
        reader = MultiFormatReader(str(sample_csv_file))
        rows = reader.convert_file(output_path)

        assert rows == 5
        text = output_path.read_text(encoding="utf-8")
        assert "\t" in text.splitlines()[0]
        reread = MultiFormatReader(str(output_path))
        assert reread.num_rows == 5
        assert reread.schema.names[0] == "id"

    def test_xlsx_schema_stays_sampled_until_full_read(self, tmp_path):
        """Schema preview stays sampled, and a later full read widens mixed types."""
        openpyxl = pytest.importorskip("openpyxl")
        file_path = tmp_path / "late-widen.xlsx"
        workbook = openpyxl.Workbook()
        worksheet = workbook.active
        worksheet.append(["value"])
        for index in range(1000):
            worksheet.append([index])
        worksheet.append(["text-after-1000"])
        workbook.save(file_path)
        workbook.close()

        reader = MultiFormatReader(str(file_path))
        assert str(reader.schema.field("value").type) == "int64"
        assert reader.num_rows == 1001

        table = reader.read_tail(1)
        assert table["value"].to_pylist() == ["text-after-1000"]

    def test_xlsx_head_reads_active_sheet_by_default(self, tmp_path):
        """Omitting --sheet should read the workbook's active sheet."""
        openpyxl = pytest.importorskip("openpyxl")
        file_path = tmp_path / "active.xlsx"
        workbook = openpyxl.Workbook()
        first = workbook.active
        first.title = "First"
        first.append(["id"])
        first.append(["first"])
        second = workbook.create_sheet("Second")
        second.append(["id"])
        second.append(["second"])
        workbook.active = second
        workbook.save(file_path)
        workbook.close()

        reader = MultiFormatReader(str(file_path))
        assert reader.read_head(1)["id"].to_pylist() == ["second"]

    def test_xlsx_full_read_parses_workbook_once(self, tmp_path, monkeypatch):
        """tail and convert should parse a large sheet once, then reuse those rows."""
        openpyxl = pytest.importorskip("openpyxl")
        python_calamine = pytest.importorskip("python_calamine")
        file_path = tmp_path / "once.xlsx"
        workbook = openpyxl.Workbook()
        worksheet = workbook.active
        worksheet.append(["id"])
        for index in range(1200):
            worksheet.append([index])
        workbook.save(file_path)
        workbook.close()

        calls = {"count": 0}
        original_load = python_calamine.load_workbook

        def wrapped_load(path):
            calls["count"] += 1
            return original_load(path)

        monkeypatch.setattr(python_calamine, "load_workbook", wrapped_load)

        reader = MultiFormatReader(str(file_path))
        assert reader.read_tail(1)["id"].to_pylist() == [1199]
        assert calls["count"] == 1

        calls["count"] = 0
        output_path = tmp_path / "once.parquet"
        converter = MultiFormatReader(str(file_path))
        seen_totals = []
        converter.convert_file(
            output_path, progress_callback=lambda current, total: seen_totals.append(total)
        )
        assert calls["count"] == 1
        assert seen_totals
        assert seen_totals[-1] == 1200

    def test_csv_convert_progress_does_not_require_a_known_total(self, sample_csv_file, tmp_path):
        """CSV convert should stream once and report an unknown progress total."""
        seen = []
        reader = MultiFormatReader(str(sample_csv_file))
        reader.convert_file(
            tmp_path / "out.parquet",
            progress_callback=lambda current, total: seen.append((current, total)),
        )
        assert seen
        assert all(total == 0 for _current, total in seen)

    def test_collect_tail_slices_trailing_batches(self):
        """Tail keeps the trailing batches, including a null that starts the window."""
        from parq.formats._common import _collect_tail_from_batches

        schema = pa.schema([("id", pa.int64()), ("name", pa.string())])
        batches = [
            pa.record_batch(
                [pa.array([1, 2]), pa.array(["a", None])],
                schema=schema,
            ),
            pa.record_batch(
                [pa.array([3, 4, 5]), pa.array(["c", "d", "e"])],
                schema=schema,
            ),
        ]

        table = _collect_tail_from_batches(batches, 4, schema)
        assert table["id"].to_pylist() == [2, 3, 4, 5]
        assert table["name"].to_pylist() == [None, "c", "d", "e"]

    def test_csv_encoding_decodes_gbk(self, tmp_path):
        """An explicit encoding should decode bytes the default UTF-8 read would reject."""
        file_path = tmp_path / "gbk.csv"
        file_path.write_bytes("id,name\n1,张三\n".encode("gbk"))

        reader = MultiFormatReader(str(file_path), encoding="gbk")
        assert reader.read_head(1)["name"].to_pylist() == ["张三"]

    def test_default_encoding_rejects_undecoded_csv_column(self, tmp_path):
        """A column PyArrow would keep as raw bytes should fail before any row is returned."""
        file_path = tmp_path / "gbk.csv"
        file_path.write_bytes("id,name\n1,张三\n".encode("gbk"))

        reader = MultiFormatReader(str(file_path))
        with pytest.raises(ValueError, match="Could not decode column 'name' as utf8"):
            reader.schema

    def test_default_encoding_rejects_undecoded_csv_header(self, tmp_path):
        """A GBK header should fail with the encoding error, naming its 1-based column."""
        file_path = tmp_path / "gbk.csv"
        file_path.write_bytes("id,姓名\n1,张三\n".encode("gbk"))

        reader = MultiFormatReader(str(file_path))
        with pytest.raises(ValueError, match="Could not decode column 2 header as utf8"):
            reader.schema

        decoded = MultiFormatReader(str(file_path), encoding="gbk")
        table = decoded.read_head(1)
        assert table.column_names == ["id", "姓名"]
        assert table["姓名"].to_pylist() == ["张三"]

    def test_invalid_utf8_after_first_block_names_the_column(self, tmp_path):
        """A bad byte past the first block should use the encoding error and the column name."""
        file_path = tmp_path / "late.csv"
        row = "1," + ("x" * 80) + "\n"
        file_path.write_bytes(("id,name\n" + (row * 20000)).encode("utf-8") + b"2,bad\xff\n")

        reader = MultiFormatReader(str(file_path))
        assert reader.schema.names == ["id", "name"]
        with pytest.raises(ValueError, match="Could not decode column 'name' as utf8"):
            _ = reader.num_rows

    def test_utf16_reads_fail_with_an_encoding_error(self, tmp_path):
        """UTF-16 bytes should not be reported as the wrong number of columns."""
        bom = tmp_path / "bom.csv"
        bom.write_bytes("id,name\n1,张三\n".encode("utf-16"))
        with pytest.raises(ValueError, match="utf-16"):
            MultiFormatReader(str(bom)).schema
        decoded = MultiFormatReader(str(bom), encoding="utf-16")
        assert decoded.read_head(1)["name"].to_pylist() == ["张三"]

        big_endian = tmp_path / "be.csv"
        big_endian.write_bytes("id,name\n1,alice\n".encode("utf-16-be"))
        with pytest.raises(ValueError, match="NUL bytes"):
            MultiFormatReader(str(big_endian)).schema

    def test_ragged_csv_keeps_the_parse_error(self, tmp_path):
        """A short row stays a parse error, including text that looks like an encoding failure."""
        cases = {
            "short.csv": b"id,name\n1,alice\n2\n",
            "phrase.csv": b"id,name\n1,alice\ninvalid UTF8\n",
            "nul.csv": b"id,name\n1,alice\n1\x00\n",
        }
        for name, payload in cases.items():
            file_path = tmp_path / name
            file_path.write_bytes(payload)
            with pytest.raises(pa.ArrowInvalid, match="Expected 2 columns"):
                MultiFormatReader(str(file_path)).schema

    def test_unknown_encoding_is_rejected(self, tmp_path):
        """A codec Python does not know should fail before CSV parsing."""
        file_path = tmp_path / "data.csv"
        file_path.write_text("id\n1\n", encoding="utf-8")

        with pytest.raises(ValueError, match="Unknown encoding"):
            MultiFormatReader(str(file_path), encoding="nope")
        with pytest.raises(ValueError, match="Unknown encoding"):
            MultiFormatReader(str(file_path), encoding="rot_13")
        with pytest.raises(ValueError, match="Unknown encoding"):
            MultiFormatReader(str(file_path), encoding="punycode")

    def test_unknown_encoding_is_ignored_for_non_text_inputs(self, tmp_path):
        """--encoding only describes CSV/TSV bytes, so parquet and xlsx must not fail."""
        parquet_file = tmp_path / "data.parquet"
        pq.write_table(pa.table({"id": [1]}), parquet_file)

        reader = MultiFormatReader(str(parquet_file), encoding="bogus")
        try:
            assert reader.schema.names == ["id"]
        finally:
            reader.close()

        openpyxl = pytest.importorskip("openpyxl")
        workbook = openpyxl.Workbook()
        worksheet = workbook.active
        worksheet.append(["id"])
        worksheet.append([1])
        xlsx_file = tmp_path / "data.xlsx"
        workbook.save(xlsx_file)
        workbook.close()

        with MultiFormatReader(str(xlsx_file), encoding="bogus") as xlsx_reader:
            assert xlsx_reader.schema.names == ["id"]

    def test_diff_xlsx_reports_changed_rows(self, tmp_path):
        """diff should compare two workbooks without converting them first."""
        openpyxl = pytest.importorskip("openpyxl")

        def write_workbook(path: Path, value: str) -> None:
            workbook = openpyxl.Workbook()
            worksheet = workbook.active
            worksheet.append(["id", "value"])
            worksheet.append([1, "same"])
            worksheet.append([2, value])
            workbook.save(path)
            workbook.close()

        left = tmp_path / "left.xlsx"
        right = tmp_path / "right.xlsx"
        write_workbook(left, "left")
        write_workbook(right, "right")

        result = diff_files(left, right, ["id"])
        assert result["changed_count"] == 1
        assert result["only_left_count"] == 0
        assert result["only_right_count"] == 0

    def test_diff_widened_number_text_is_not_an_edit(self, tmp_path):
        """str(number) is the widened cell. Any other text is still an edit."""
        openpyxl = pytest.importorskip("openpyxl")

        def write_workbook(path: Path, late: object) -> None:
            workbook = openpyxl.Workbook()
            worksheet = workbook.active
            worksheet.append(["id", "value"])
            worksheet.append([1, 1])
            worksheet.append([2, late])
            workbook.save(path)
            workbook.close()

        left = tmp_path / "left.xlsx"
        same_text = tmp_path / "same.xlsx"
        other_text = tmp_path / "other.xlsx"
        write_workbook(left, 2)
        write_workbook(same_text, "2")
        write_workbook(other_text, "note")

        same = diff_files(left, same_text, ["id"])
        changed = diff_files(left, other_text, ["id"])
        summary = diff_files(left, same_text, ["id"], summary_only=True)

        assert same["changed_count"] == 0
        assert same["only_left_count"] == 0
        assert same["only_right_count"] == 0
        assert any(item["column"] == "value" for item in same["schema_type_mismatches"])
        assert summary["schema_type_mismatches"] == same["schema_type_mismatches"]
        assert summary["changed_rows"] == []
        assert changed["changed_count"] == 1
        assert changed["changed_rows"][0]["key"] == 2
        assert changed["changed_rows"][0]["right"]["value"] == "note"

    def test_diff_keeps_other_number_text_and_exact_keys(self, tmp_path):
        """Padded text is an edit, and the text of a number is not the same key."""
        left = tmp_path / "left.parquet"
        right = tmp_path / "right.parquet"
        pq.write_table(pa.table({"id": [1, 2, 3], "value": [1, 2, 3]}), left)
        pq.write_table(pa.table({"id": [1, 2, 3], "value": ["1", "9", "03"]}), right)

        result = diff_files(left, right, ["id"])
        assert result["changed_count"] == 2
        assert {row["key"] for row in result["changed_rows"]} == {2, 3}
        assert any(item["column"] == "value" for item in result["schema_type_mismatches"])

        key_left = tmp_path / "key-left.parquet"
        key_right = tmp_path / "key-right.parquet"
        pq.write_table(pa.table({"id": [1], "value": ["a"]}), key_left)
        pq.write_table(pa.table({"id": ["1"], "value": ["a"]}), key_right)
        keyed = diff_files(key_left, key_right, ["id"])
        assert keyed["changed_count"] == 0
        assert keyed["only_left_count"] == 1
        assert keyed["only_right_count"] == 1
        assert any(item["column"] == "id" for item in keyed["schema_type_mismatches"])

    def test_diff_xlsx_uses_types_past_the_sample_window(self, tmp_path):
        """A value after the 1000-row sample should widen the column before comparison."""
        openpyxl = pytest.importorskip("openpyxl")

        def write_workbook(path: Path, late: object) -> None:
            workbook = openpyxl.Workbook()
            worksheet = workbook.active
            worksheet.append(["id", "value"])
            for index in range(1000):
                worksheet.append([index, index])
            worksheet.append([1000, late])
            workbook.save(path)
            workbook.close()

        left = tmp_path / "left.xlsx"
        right = tmp_path / "right.xlsx"
        write_workbook(left, "late")
        write_workbook(right, 1000)

        result = diff_files(left, right, ["id"])
        mismatches = [item for item in result["schema_type_mismatches"] if item["column"] == "value"]
        assert len(mismatches) == 1
        assert mismatches[0]["left_type"] != mismatches[0]["right_type"]

    def test_xlsx_rows_are_not_cached_past_the_diff_memory_limit(self, tmp_path, monkeypatch):
        """A large sheet keeps its widened schema but drops the retained rows."""
        openpyxl = pytest.importorskip("openpyxl")
        from parq import reader as reader_module

        monkeypatch.setattr(reader_module, "DIFF_MEMORY_ROW_LIMIT", 5)

        workbook = openpyxl.Workbook()
        worksheet = workbook.active
        worksheet.append(["id", "value"])
        for index in range(20):
            worksheet.append([index, index])
        file_path = tmp_path / "big.xlsx"
        workbook.save(file_path)
        workbook.close()

        with MultiFormatReader(str(file_path)) as reader:
            reader._ensure_xlsx_types_for_full_read()
            assert reader._xlsx_cached_rows == []
            table = reader.read_columns()
            assert table.num_rows == 20
            assert table["value"].to_pylist() == list(range(20))
