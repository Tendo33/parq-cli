# Changelog

## Unreleased

- `--all-text` reads every CSV/TSV column as text, before or after the subcommand. Leading zeros survive, and a column that turns from numbers to text late in the file can be read. The type error for such a column now suggests the flag.
- `count` counts CSV rows whose values do not fit the inferred column type instead of failing.
- `merge` matches columns by name, so column order may differ, and widens integers and floats (`int32` with `int64`, `int64` with `double`), decimals of different precision, and timestamp units. A value that does not fit is an error naming the file and column. Decimals do not mix with other types. Files with identical repeated column names can be merged. `merge --fill-missing` writes nulls for a column an input does not have; without it that stays an error. Merging CSV reads each file once in rich mode too.
- CSV output writes list, struct, and map columns as JSON text; these conversions used to fail. XLSX output writes them as JSON as well, instead of Python `repr` text.
- XLSX output keeps text that starts with `=` or `#` as text; it used to become a formula or an error value. Numbers with more than 15 digits before the decimal point and time-zone-aware timestamps are written as text, because Excel rounds the former and rejects the latter. A cell over 32,767 characters or a sheet over 1,048,575 data rows is an error instead of truncated or unreadable output.
- `convert` and `split` write SNAPPY-compressed Parquet from CSV and XLSX input, as `merge` already did. The files used to be uncompressed.
- The progress bar disappears once `split`, `convert`, or `merge` finishes, leaving only the result.
- `diff` compares Arrow columns directly when the keys are integers, strings, dates, or timestamps and the compared columns have matching supported types, `decimal` included. It holds both sides in memory: up to about 450 MB at the limits, where the previous path peaked near 150 MB. Inputs past that limit or past 128 MB in total, and all other types, keep the previous path. Counts are unchanged. For inputs over 100,000 rows that used to spill, `changed_rows` and the sampled keys on the larger side now follow file order, as smaller inputs already did.
- Repeated column names keep their own values in `head`, `tail`, `stats`, and XLSX output. JSON rows suffix the repeats (`d`, `d_2`); the first column used to be dropped.
- JSON output writes `null` for NaN and infinity, which are not valid JSON.
- Rich output no longer swallows bracketed text such as `timestamp[us]` or a column named `[red]c`.
- `split --force` refuses an output path that is its own input.
- `stats` reports `min` and `max` for timestamps, dates, and times, and cardinality for dictionary-encoded strings.
- Timestamps, times, and durations with sub-microsecond precision, and dates outside years 1-9999, nested ones included, are shown as text instead of failing the read or the `diff`.
- Timestamps in a named time zone can be read on systems without a time zone database, such as Windows without `tzdata`. They are shown in UTC there.
- A closed pipe (`parq head FILE | head -1`) no longer prints a read error. An unknown or empty `--columns` in Parquet `stats` and `convert`, a non-positive `--record-count`, and a merge with different column sets report what is wrong.

## 0.2.7

- `diff --summary-only` on large aligned Parquet snapshots (over 100,000 rows, single strictly increasing non-null integer key, matching schemas) now compares batches directly in Arrow instead of materializing Python rows and spilling partitions to temporary files, while falling back to the bounded/partitioned path whenever keys or types require it.
- `stats` computes numeric `min` and `max` in a single `pyarrow.compute.min_max` pass and selects categorical `top_values` with `heapq.nlargest` instead of sorting all distinct values.
- Enabled additional Ruff suppression and comment hygiene lint rules (`PGH003`, `PGH004`, `TD005`, `FIX001`, `FIX003`, `FIX004`, `ERA001`, `RUF100`).

## 0.2.6

- Rewrote both README editions, fixed stale documentation links, unified screenshots under `docs/screenshots`, and consolidated agent instructions in `AGENTS.md`.

## 0.2.5

- `diff` on inputs large enough to spill samples the smallest differing keys, matching what a smaller input reports. Each partition used to keep its own smallest keys and the merge kept whichever partition came first, so a spilled diff could report keys that were not the smallest in the file. Counts were never affected, only the `only_left` / `only_right` samples in `plain` and `json` output.
- `diff` partitions into half the row limit per bucket instead of aiming at the limit itself. Hash partitioning is uneven, so most buckets landed just over the threshold and partitioned a second time, rewriting the rows into temporary files two to three times. A 1,000,000-row diff against a 1,000,000-row file now takes about 5.1 s instead of 8.4 s on the same machine.
- `diff` reads rows as tuples rather than building a dict per row, and compares comparable values with plain tuple equality before falling back to the per-cell NaN-aware comparison. A key part is normalized once instead of twice.
- A partition still writes at most 32 buckets, so the smaller target only changes inputs below roughly 3.2 million rows: those split into twice as many, half-sized temporary files. At or above that size both limits clamp to 32 buckets and behave identically.

## 0.2.4

- CSV and TSV reads accept `--encoding` (default `utf8`). The flag works before a subcommand and on it, and the subcommand value wins. An unknown name fails with `Unknown encoding`. Writes stay UTF-8.
- `--encoding` is only validated for CSV and TSV input. A script that passes it globally no longer fails on a parquet or xlsx file.
- A CSV or TSV column that cannot be decoded with `--encoding` fails the read, including a header whose name is not valid in that encoding. A bad byte after the first block names that column. UTF-16 read as UTF-8 reports the NUL bytes instead of a column-count error. PyArrow would otherwise return an undecoded data column as raw bytes.
- `--encoding punycode` is rejected. PyArrow passes a buffer to that decoder and it raises AttributeError.
- `diff` reads `.xlsx` files. It parses the selected sheet in full so a value past the first 1000 rows can widen a column before types are compared. Rows are kept only up to 100,000 per side; a larger sheet is parsed again in batches instead of held in memory.
- A type difference stays in `schema_type_mismatches`, including with `--summary-only`. The text produced by `str(value)` when a number, date, or boolean is widened is not a cell edit, in any input format. Any other text is. Keys stay exact, so `1` and `"1"` do not match.
- `diff` can sample rows whose keys are null next to numbers or strings. A Decimal NaN key matches another Decimal NaN. A list or struct column used as a key is rejected with the column name.
- Parquet `head` stops after the requested rows, including inside one large row group. A preview no longer reads that whole group.
- Streamed `tail` keeps the trailing Arrow batches and slices them. CSV `tail` no longer converts every cell to Python.

## 0.2.3

- `merge --force` and `convert --force` replace an existing output file only after the new file is fully written. A schema mismatch or a write error leaves the previous file in place, and the temporary file is removed, including on Windows.
- `diff` treats NaN as equal to NaN, including when NaN is the key.
- `diff` and `merge` close Parquet file handles when they finish.
- JSON table output summarizes binary values, matching rich and plain output.
- `split --force` replaces existing part files only after every part is written. A later write error leaves the previous parts in place.
- Column stats ignore NaN when computing min, max, and mean. Nulls are still counted separately, and NaN stays in the non-null count.
- An empty, multi-character, or non-ASCII `--delimiter` is rejected with `delimiter must be a single ASCII character` before CSV parsing or writing.
- `stats --limit`, `stats --top-n`, and `diff --limit` reject negative values instead of slicing from the end. Zero still means an empty result.
- Selecting a duplicated column name reports that the name cannot be selected, instead of claiming the column does not exist. A unique column in the same file can still be selected.
- `diff` compares repeated column names by position. A diff that would compare those names by default asks for `--columns` instead of claiming the column does not exist.

## 0.2.2

- `merge --force` and `convert` now refuse an output path that is one of the inputs. Previously `--force` deleted that input before reading it.
- XLSX workbook XML is parsed with `defusedxml` (added to the `xlsx` extra).
- Table output escapes cell markup and summarizes binary values (#4).
- Errors include the file path (#5).
- Dependency security updates: certifi, urllib3, idna, pygments, cryptography, pyarrow.

## 0.2.1

- `diff` and `merge` honor the global `--delimiter` and `--sheet` options.
- `.tsv` is a supported output format for `convert`, `split`, and `merge`.
- XLSX `schema` still samples the first 1000 rows. Full reads widen a column when a later row does not fit that sample.
- String cardinality and top values stay exact past 10,000 distinct values. Nulls are not counted as empty strings.
- `diff` spills inputs larger than 100,000 rows per side into temporary files.
- `split --record-count` progress stays indeterminate while the total is still unknown.
- PyPI uploads run from a `v*` tag and use the repository `PYPI_API_TOKEN`.
- XLSX reads use `python-calamine`. A full read parses the workbook once and reuses those rows.
- CSV `convert` no longer counts every row before writing when a progress bar is shown.
- `--output`, `--delimiter`, and `--sheet` work before a subcommand and on the subcommand. The value on the subcommand wins when both are set.

## 0.2.0

- Inspect, split, convert, diff, and merge Parquet, CSV, TSV, and XLSX files.
