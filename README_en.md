<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.svg">
  <img alt="parq-cli" src="docs/assets/hero-light.svg" width="100%">
</picture>

<br/>

<p><strong>Inspect, split, convert, diff, and merge Parquet, CSV, TSV, and XLSX files from the terminal without loading whole large tables into memory.</strong></p>

<p>
  <a href="https://pypi.org/project/parq-cli/"><img src="https://img.shields.io/pypi/v/parq-cli?style=flat-square&label=PyPI&labelColor=18181B&color=06B6D4&logo=pypi&logoColor=FFFFFF" alt="PyPI" /></a>
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/Python-3.10%2B-27272A?style=flat-square&labelColor=18181B&logo=python&logoColor=E4E4E7" alt="Python 3.10+" /></a>
  <a href="https://arrow.apache.org/docs/python/"><img src="https://img.shields.io/badge/PyArrow-18%2B-27272A?style=flat-square&labelColor=18181B&logo=apache&logoColor=E4E4E7" alt="PyArrow 18+" /></a>
  <a href="https://typer.tiangolo.com/"><img src="https://img.shields.io/badge/Typer-0.15%2B-27272A?style=flat-square&labelColor=18181B&logo=fastapi&logoColor=E4E4E7" alt="Typer 0.15+" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-3F3F46?style=flat-square&labelColor=18181B" alt="License MIT" /></a>
</p>

<p>
  <a href="#quick-start">Quick Start</a> &nbsp;&middot;&nbsp;
  <a href="#capabilities">Capabilities</a> &nbsp;&middot;&nbsp;
  <a href="#architecture">Architecture</a> &nbsp;&middot;&nbsp;
  <a href="#reference">Reference</a>
</p>

<sub><a href="README.md">简体中文</a> &nbsp;·&nbsp; <strong>English</strong></sub>

</div>

---

## Capabilities

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>01 · Unified Multi-Format Engine</h3>
      One CLI across <code>.parquet</code>, <code>.csv</code>, <code>.tsv</code>, and <code>.xlsx</code>. Automatic TSV tab detection, custom <code>--delimiter</code> and <code>--encoding</code> for delimited text, and <code>python-calamine</code> + <code>defusedxml</code> sheet selection by name or 0-based index.
    </td>
    <td width="50%" valign="top">
      <h3>02 · Bounded-Memory Streaming</h3>
      Lazy imports keep CLI startup fast while PyArrow streams batches cleanly. Parquet reads footer metadata and stops early inside large row groups; CSV streams in a single pass; large <code>diff</code> spills hash-partitioned temp files past 100K rows/side or compares aligned Parquet snapshots directly in Arrow.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>03 · Three Stable Output Modes</h3>
      Switch cleanly between <code>rich</code> (terminal tables with non-UTF-8 Windows fallback), <code>plain</code> (tab-separated text for shell pipelines), and <code>json</code> (structured payloads for scripts and automation).
    </td>
    <td width="50%" valign="top">
      <h3>04 · Safe Writes & Overwrite Guards</h3>
      <code>convert</code>, <code>split</code>, and <code>merge</code> refuse overwriting existing files or input paths by default. Passing <code>--force</code> / <code>-F</code> replaces targets only after every new file finishes writing cleanly.
    </td>
  </tr>
</table>

<div align="center">
  <img src="docs/screenshots/parquet-concept.webp" alt="Parquet, CSV, TSV, and XLSX inputs flowing into one read path that yields uniform rows and columns" width="760">
  <br/>
  <sub>Four tabular formats routed through one Arrow batch pipeline across 10 subcommands and 3 output modes</sub>
</div>

---

## Quick Start

### Installation

```bash
pip install parq-cli
```

Install the optional extra for `.xlsx` support (`python-calamine` + `defusedxml` for reads, `openpyxl` for writes):

```bash
pip install "parq-cli[xlsx]"
```

### Common Workflows

```bash
# Inspect metadata, schema, preview rows, and row counts
parq meta data.parquet
parq meta --fast large.csv
parq schema report.xlsx
parq head -n 10 --columns id,name data.csv
parq tail -n 20 data.csv
parq count data.parquet

# Lightweight column statistics (numeric summaries + exact string/bool/date cardinality & top values)
parq stats sales.parquet --columns amount,category --limit 10 --top-n 10

# Format conversion and splitting (format follows target suffix: .parquet / .csv / .tsv / .xlsx)
parq convert raw.xlsx cleaned.parquet
parq split data.csv --record-count 100000 -n "chunks/part-%03d.csv"

# Keyed dataset diff and compatible file merge
parq diff old.parquet new.parquet --key id --columns status,amount
parq merge chunks/*.parquet merged.parquet --force

# TSV auto-detection, custom delimiters/encodings, and XLSX sheet selection
parq head data.tsv
parq head --delimiter ";" --encoding gbk legacy.csv
parq head --sheet "Sales" report.xlsx
```

> [!TIP]
> Add `--output json` (or `--output plain`) to any command for scripting and CI pipelines. For very large CSV or XLSX files, run `parq meta --fast` to skip expensive full row counts.

---

## Architecture

Every subcommand follows one pipeline: the file extension selects a format reader, the reader streams bounded-memory Arrow record batches, and the command engine hands results to the selected output formatter.

```mermaid
%%{init: {'theme': 'base', 'themeVariables': {'primaryColor': '#18181B', 'primaryTextColor': '#F4F4F5', 'primaryBorderColor': '#3F3F46', 'lineColor': '#71717A', 'secondaryColor': '#27272A', 'tertiaryColor': '#09090B', 'fontFamily': 'ui-sans-serif, system-ui, sans-serif'}}}%%
flowchart LR
    A["parq COMMAND FILE<br/>global + subcommand options"] --> B["Format Dispatch<br/>.parquet / .csv / .tsv / .xlsx"]
    B --> C["Parquet / CSV / XLSX Reader<br/>footer · 1 MiB blocks · calamine"]
    C --> D["PyArrow Record Batches<br/>lazy, bounded memory"]
    D --> E["Command Engine<br/>inspect · split · stats · convert · diff · merge"]
    E --> F["Output Formatter<br/>rich · plain · json"]

    classDef surface fill:#18181B,stroke:#3F3F46,color:#F4F4F5,stroke-width:1.2px
    classDef accent fill:#06B6D4,stroke:#06B6D4,color:#09090B,stroke-width:1.4px
    class A,B,C,E,F surface
    class D accent
```

### Supported Formats

| Command | Parquet (`.parquet`) | CSV (`.csv`) | TSV (`.tsv`) | XLSX (`.xlsx`) |
| --- | :---: | :---: | :---: | :---: |
| `meta` / `schema` / `count` | yes | yes | yes | yes |
| `head` / `tail` | yes | yes | yes | yes |
| `stats` | yes | yes | yes | yes |
| `split` / `convert` / `merge` | yes | yes | yes | yes |
| `diff` | yes | yes | yes | yes |

> [!NOTE]
> XLSX formula cells return Excel's cached value (uncached formulas read as null). CSV/TSV reads default to UTF-8; passing another codec with `--encoding` (such as `gbk`) fails fast if any header or column cannot decode cleanly. All writes stay UTF-8.

---

## Reference

| Command | Purpose | Key Flags |
| --- | --- | --- |
| `parq meta FILE` | File-level metadata (format, columns, size, row groups) | `--fast` |
| `parq schema FILE` | Column names, Arrow types, and nullability | — |
| `parq head FILE` / `tail FILE` | Preview first or last N rows (default 5) | `-n`, `--columns` |
| `parq count FILE` | Return total row count | — |
| `parq split FILE` | Split by target file count or records per file | `--file-count`, `--record-count`, `-n`, `--force` |
| `parq stats FILE` | Per-column summaries, exact cardinality, and top values | `--columns`, `--limit`, `--top-n` |
| `parq convert SOURCE OUTPUT` | Stream-convert between Parquet, CSV, TSV, and XLSX | `--columns`, `--force` |
| `parq diff LEFT RIGHT` | Compare two datasets by key and schema | `--key`, `--columns`, `--summary-only`, `--limit` |
| `parq merge IN1 IN2 ... OUT` | Merge multiple schema-compatible files | `--force` |

> [!IMPORTANT]
> `--output`, `--delimiter`, `--sheet`, and `--encoding` work both before and on a subcommand; when set in both places, the **subcommand flag wins**. On `convert`, `--output` / `-o` still controls display formatting while the destination file is the `OUTPUT` positional argument.

<details>
<summary><strong>Full CLI Command Reference</strong></summary>

### `meta` and `schema`

```bash
parq meta FILE
parq meta --fast FILE
parq schema FILE
```

- `meta` displays path, format, column count, file size, row-group count, and (when available) row count and Parquet-specific metadata. `--fast` skips full row scans on large CSV/XLSX files.
- `schema` displays column names, Arrow types, and nullability.

### `head`, `tail`, and `count`

```bash
parq head -n 20 --columns id,name FILE
parq tail -n 20 --columns id,name FILE
parq count FILE
```

- Default preview is `5` rows; `--columns` takes a comma-separated list.
- Missing files return a readable error with exit code `1`; header-only CSV/XLSX returns an empty preview preserving columns; completely empty CSV returns `Empty CSV file`.

### `split`

```bash
parq split FILE --file-count 4 -n "chunks/part-%02d.parquet"
parq split FILE --record-count 100000 -n "chunks/part-%03d.csv" --force
```

- Pass exactly one of `--file-count` or `--record-count`. Output format follows the `--name-format` (`-n`) extension (`.parquet`, `.csv`, `.tsv`, `.xlsx`).
- Existing targets raise an error unless `--force` / `-F` is supplied, which replaces existing parts only after all new parts succeed.

### `stats`

```bash
parq stats FILE --columns amount,category --limit 20 --top-n 10
```

- Numeric columns report `count`, `null_count`, `min`, `max`, `mean` (ignoring `NaN` in aggregates while keeping `NaN` in non-null count).
- String, boolean, and date columns also report exact `cardinality` and `top_values` (remains exact past 10,000 distinct values; nulls stay in `null_count`).
- Defaults: `--limit 50`, `--top-n 5` (set `0` to suppress top values).

### `convert`

```bash
parq convert SOURCE OUTPUT --columns id,name,status --force
```

- Output format follows the `OUTPUT` suffix; refuses writing to the input file path.
- Displays a live progress bar (indeterminate for CSV since total row count is unknown up front).

### `diff`

```bash
parq diff LEFT RIGHT --key id
parq diff LEFT RIGHT --key id1,id2 --columns status,amount --limit 20
parq diff LEFT RIGHT --key id --summary-only --output json
```

- `--key` is required (single or comma-separated composite key). Duplicate keys on either side error immediately; list and struct columns cannot be keys.
- Reports row-count delta, left-only/right-only samples, modified rows on selected columns, schema-only columns, and same-name type mismatches (`schema_type_mismatches`).
- Type differences are always reported. Widened `str(value)` text is not counted as a cell edit; other text changes are. Keys match by exact value (`1` and `"1"` do not match), with `NaN == NaN`.
- `--delimiter`, `--encoding`, and `--sheet` apply to both inputs.

### `merge`

```bash
parq merge INPUT1 INPUT2 OUTPUT
parq merge chunks/*.parquet merged.parquet --force
```

- The final positional argument is the output path, whose suffix determines output format. Input schemas must match or be safely unifiable by Arrow.
- Refuses overwriting any input file; global `--delimiter`, `--encoding`, and `--sheet` apply to every input.

</details>

<details>
<summary><strong>Global Options & Output Modes</strong></summary>

| Flag | Short | Description | Default |
| --- | --- | --- | --- |
| `--version` | `-v` | Print version (place before subcommand: `parq --version`) | — |
| `--output` | `-o` | Output mode: `rich` \| `plain` \| `json` | `rich` |
| `--delimiter` | `-d` | Single-ASCII delimiter for CSV/TSV (`.tsv` defaults to tab) | `,` |
| `--encoding` | — | Input encoding for CSV/TSV (e.g., `utf8`, `gbk`); writes stay UTF-8 | `utf8` |
| `--sheet` | — | XLSX sheet name or 0-based index (all-digit strings are indices) | active sheet |
| `--help` | — | Show help message | — |

| Mode | Best for |
| --- | --- |
| `rich` | Interactive terminal reading (safe heading fallback on non-UTF-8 Windows consoles) |
| `plain` | Low-overhead tab-separated text for `awk` / `cut` shell pipelines |
| `json` | Stable structured JSON for scripts and CI integrations |

```bash
parq meta data.parquet --output json
parq --output plain stats data.csv
parq diff left.parquet right.parquet --key id --summary-only --output json
```

</details>

<details>
<summary><strong>Large File Notes & Memory Guarantees</strong></summary>

- **Parquet**: Metadata and row counts read straight from the footer. `head` stops once requested rows are fetched (even inside a single large row group); `tail` reads only the trailing row groups.
- **CSV / TSV**: PyArrow infers types in 1 MiB blocks. `tail` scans once and slices trailing Arrow batches; `split --record-count` and `convert` stream in a single pass with an indeterminate progress bar.
- **XLSX**: `schema` and short `head` sample the first 1,000 rows. `count`, `tail`, `stats`, `convert`, `split`, `merge`, and `diff` parse the selected sheet once via `python-calamine`, widen columns when later rows require it, and reuse those rows.
- **Large `diff`**:
  - Past 100,000 rows on either side, rows are hash-partitioned into temporary Parquet files instead of holding all keys in memory.
  - For aligned Parquet snapshots (>100,000 rows, single strictly increasing non-null integer key, matching schemas), `diff --summary-only` compares Arrow batches directly without materializing Python rows or spilling temp partitions.
- For repeated analytical workflows on large files, converting CSV/XLSX to Parquet once with `parq convert` delivers the best throughput.

</details>

<details>
<summary><strong>Development, Testing & Documentation</strong></summary>

```bash
# Install dev dependencies (pick one)
uv sync --extra dev
pip install -e ".[dev]"

# Run CLI, test suite, and linter
python -m parq --help
pytest -m "not performance"
pytest tests/test_performance.py -m performance -q -s
ruff check parq tests
pytest --cov=parq --cov-report=html
```

Related documentation:

- [docs/QUICKSTART.md](docs/QUICKSTART.md) — guided walkthrough with sample data generation
- [examples/README.md](examples/README.md) — sample files and worked examples
- [docs/RELEASE.md](docs/RELEASE.md) — release and PyPI publishing checklist
- [CHANGELOG.md](CHANGELOG.md) — version history

</details>

---

<div align="center">
  <sub>Licensed under <a href="LICENSE">MIT</a> &nbsp;·&nbsp; Built by <a href="https://github.com/Tendo33">Simon Sun (@Tendo33)</a></sub>
</div>
