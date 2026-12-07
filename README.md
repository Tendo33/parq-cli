<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.svg">
  <img alt="parq-cli" src="docs/assets/hero-light.svg" width="100%">
</picture>

<br/>

<p><strong>在终端里检查、拆分、转换、对比与合并 Parquet、CSV、TSV 和 XLSX 表格文件，启动轻快，大文件不整表载入内存。</strong></p>

<p>
  <a href="https://pypi.org/project/parq-cli/"><img src="https://img.shields.io/pypi/v/parq-cli?style=flat-square&label=PyPI&labelColor=18181B&color=06B6D4&logo=pypi&logoColor=FFFFFF" alt="PyPI" /></a>
  <a href="https://www.python.org/downloads/"><img src="https://img.shields.io/badge/Python-3.10%2B-27272A?style=flat-square&labelColor=18181B&logo=python&logoColor=E4E4E7" alt="Python 3.10+" /></a>
  <a href="https://arrow.apache.org/docs/python/"><img src="https://img.shields.io/badge/PyArrow-18%2B-27272A?style=flat-square&labelColor=18181B&logo=apache&logoColor=E4E4E7" alt="PyArrow 18+" /></a>
  <a href="https://typer.tiangolo.com/"><img src="https://img.shields.io/badge/Typer-0.15%2B-27272A?style=flat-square&labelColor=18181B&logo=fastapi&logoColor=E4E4E7" alt="Typer 0.15+" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-3F3F46?style=flat-square&labelColor=18181B" alt="License MIT" /></a>
</p>

<p>
  <a href="#快速开始">快速开始</a> &nbsp;&middot;&nbsp;
  <a href="#核心能力">核心能力</a> &nbsp;&middot;&nbsp;
  <a href="#执行架构">执行架构</a> &nbsp;&middot;&nbsp;
  <a href="#命令参考">命令参考</a>
</p>

<sub><strong>简体中文</strong> &nbsp;·&nbsp; <a href="README_en.md">English</a></sub>

</div>

---

## 核心能力

<table>
  <tr>
    <td width="50%" valign="top">
      <h3>01 · 统一多格式读取</h3>
      同一套 CLI 命令覆盖 <code>.parquet</code>、<code>.csv</code>、<code>.tsv</code> 与 <code>.xlsx</code>。支持按扩展名自动识别 TSV、自定义 <code>--delimiter</code> 与 <code>--encoding</code>，以及基于 <code>python-calamine</code> + <code>defusedxml</code> 的 XLSX 工作表按名/按序号读取。
    </td>
    <td width="50%" valign="top">
      <h3>02 · 有界内存流式处理</h3>
      基于 PyArrow 分批读取，惰性导入保持启动轻快。Parquet 直接读取 footer 并支持 row group 内部提前停止，CSV 单遍流式拆分/转换，大文件 <code>diff</code> 超过单侧 10 万行自动按主键散列落盘，或在对齐的 Parquet 快照上走 Arrow 直接批对比。
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <h3>03 · 三种稳定输出契约</h3>
      内置 <code>rich</code>（终端表格，非 UTF-8 Windows 终端自动安全降级）、<code>plain</code>（制表符分隔，适合 shell 管道）与 <code>json</code>（结构化结果，适合自动化与脚本集成）三种输出模式。
    </td>
    <td width="50%" valign="top">
      <h3>04 · 安全写盘与覆盖保护</h3>
      <code>convert</code>、<code>split</code>、<code>merge</code> 默认拒绝覆盖既有目标文件或覆盖输入路径自身；传入 <code>--force</code> / <code>-F</code> 时仅在全部新文件写完后原子替换，出错不破坏原文件。
    </td>
  </tr>
</table>

<div align="center">
  <img src="docs/screenshots/parquet-concept.webp" alt="Parquet、CSV、TSV、XLSX 四种表格输入汇入同一条读取路径，输出统一的行列结果" width="760">
  <br/>
  <sub>四种表格输入汇入同一条 Arrow 读取路径，统一服务 10 个子命令与 3 种输出模式</sub>
</div>

---

## 快速开始

### 安装

```bash
pip install parq-cli
```

需要读写 `.xlsx` 时安装可选依赖（读取用 `python-calamine` 与 `defusedxml`，写出用 `openpyxl`）：

```bash
pip install "parq-cli[xlsx]"
```

### 常用工作流

```bash
# 快速探查元数据、schema、前几行与总行数
parq meta data.parquet
parq meta --fast large.csv
parq schema report.xlsx
parq head -n 10 --columns id,name data.csv
parq tail -n 20 data.csv
parq count data.parquet

# 轻量列统计（数值列统计 + 字符串/布尔/时间列的精确基数与 top values）
parq stats sales.parquet --columns amount,category --limit 10 --top-n 10

# 格式转换与文件拆分（输出格式由目标后缀决定，支持 .parquet / .csv / .tsv / .xlsx）
parq convert raw.xlsx cleaned.parquet
parq split data.csv --record-count 100000 -n "chunks/part-%03d.csv"

# 主键对比与兼容文件合并
parq diff old.parquet new.parquet --key id --columns status,amount
parq merge chunks/*.parquet merged.parquet --force

# 读取 TSV、自定义分隔符、指定编码或指定 XLSX 工作表
parq head data.tsv
parq head --delimiter ";" --encoding gbk legacy.csv
parq head --sheet "Sales" report.xlsx
```

> [!TIP]
> 在脚本或 CI 中消费结果时，给任意命令加上 `--output json`（或 `--output plain`）；探查超大 CSV / XLSX 文件时优先使用 `parq meta --fast` 跳过全表行数统计。

---

## 执行架构

所有子命令共享同一条执行链路：按文件后缀分派格式 reader，产出有界内存的 Arrow batch，再由子命令逻辑与输出格式化器渲染。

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

### 格式支持矩阵

| 命令 | Parquet (`.parquet`) | CSV (`.csv`) | TSV (`.tsv`) | XLSX (`.xlsx`) |
| --- | :---: | :---: | :---: | :---: |
| `meta` / `schema` / `count` | 支持 | 支持 | 支持 | 支持 |
| `head` / `tail` | 支持 | 支持 | 支持 | 支持 |
| `stats` | 支持 | 支持 | 支持 | 支持 |
| `split` / `convert` / `merge` | 支持 | 支持 | 支持 | 支持 |
| `diff` | 支持 | 支持 | 支持 | 支持 |

> [!NOTE]
> XLSX 公式单元格读取的是 Excel 已保存的缓存值，没有缓存的公式会返回空值。CSV / TSV 默认按 UTF-8 读取，使用 `--encoding` 指定其它编码（如 `gbk`）时若列名或数据字节解码失败会立即报错；所有写出文件统一为 UTF-8。

---

## 命令参考

| 命令 | 用途 | 关键选项 |
| --- | --- | --- |
| `parq meta FILE` | 查看文件级元数据（格式、列数、大小、row group 等） | `--fast` |
| `parq schema FILE` | 查看列名、Arrow 类型与 nullable 属性 | — |
| `parq head FILE` / `tail FILE` | 预览前 N 行或后 N 行（默认 5 行） | `-n`, `--columns` |
| `parq count FILE` | 统计总行数 | — |
| `parq split FILE` | 按文件数或单文件记录数拆分 | `--file-count`, `--record-count`, `-n`, `--force` |
| `parq stats FILE` | 计算列级汇总、基数与 Top N 频次 | `--columns`, `--limit`, `--top-n` |
| `parq convert SOURCE OUTPUT` | 在 Parquet / CSV / TSV / XLSX 间流式转换 | `--columns`, `--force` |
| `parq diff LEFT RIGHT` | 按主键对比两份数据集的行与 schema 差异 | `--key`, `--columns`, `--summary-only`, `--limit` |
| `parq merge IN1 IN2 ... OUT` | 合并多个 schema 兼容的文件 | `--force` |

> [!IMPORTANT]
> `--output`、`--delimiter`、`--sheet`、`--encoding` 既可以放在子命令之前，也可以放在子命令上；两处同时提供时以**子命令上的值**为准。在 `convert` 中 `--output` / `-o` 依然指终端显示格式，目标文件路径是位置参数 `OUTPUT`。

<details>
<summary><strong>完整子命令与参数说明（CLI Reference）</strong></summary>

### `meta` 与 `schema`

```bash
parq meta FILE
parq meta --fast FILE
parq schema FILE
```

- `meta` 输出路径、格式、列数、文件大小、row group 数量以及可用时的行数与 Parquet 元信息。`--fast` 跳过大 CSV/XLSX 的全表行数统计。
- `schema` 输出列名、类型与 nullable 信息。

### `head`、`tail` 与 `count`

```bash
parq head -n 20 --columns id,name FILE
parq tail -n 20 --columns id,name FILE
parq count FILE
```

- 默认预览 `5` 行；`--columns` 接收逗号分隔列名。
- 文件不存在返回可读错误与退出码 `1`；仅有表头的 CSV/XLSX 返回空预览并保留列名；完全空 CSV 返回 `Empty CSV file` 错误。

### `split`

```bash
parq split FILE --file-count 4 -n "chunks/part-%02d.parquet"
parq split FILE --record-count 100000 -n "chunks/part-%03d.csv" --force
```

- `--file-count` 与 `--record-count` 二选一；输出格式由 `--name-format` (`-n`) 后缀决定（支持 `.parquet` / `.csv` / `.tsv` / `.xlsx`）。
- 默认拒绝覆盖已存在的目标文件，传入 `--force` / `-F` 在全部切片写完后统一替换。

### `stats`

```bash
parq stats FILE --columns amount,category --limit 20 --top-n 10
```

- 数值列输出 `count`、`null_count`、`min`、`max`、`mean`（忽略 `NaN`，且 `NaN` 仍保留在非空计数内）。
- 字符串、布尔与时间列额外输出精确的 `cardinality` 与 `top_values`（不同值超过 10,000 个仍保持精确；空值仅计入 `null_count`）。
- 默认 `--limit 50`、`--top-n 5`（设为 `0` 关闭 top values）。

### `convert`

```bash
parq convert SOURCE OUTPUT --columns id,name,status --force
```

- 目标格式由位置参数 `OUTPUT` 的后缀决定；禁止输出路径指向输入文件本身。
- 带实时进度条；CSV 因事先未知总行数，进度条保持不确定状态。

### `diff`

```bash
parq diff LEFT RIGHT --key id
parq diff LEFT RIGHT --key id1,id2 --columns status,amount --limit 20
parq diff LEFT RIGHT --key id --summary-only --output json
```

- `--key` 必填，支持单列或逗号分隔复合主键；任一侧存在重复 key 时直接报错；列表与结构体列不可作为主键。
- 报告行数差值、仅左/仅右样本、选定列上的变更行、仅单侧 schema 列与同名异型字段（`schema_type_mismatches`）。
- 类型差异始终报告；值被放宽为字符串且等于 `str(value)` 时不视为单元格编辑，其它文本视为变更；主键按原值精确匹配（`1` 与 `"1"` 不匹配），`NaN == NaN`。
- `--delimiter`、`--encoding` 与 `--sheet` 同时作用于左右两个输入。

### `merge`

```bash
parq merge INPUT1 INPUT2 OUTPUT
parq merge chunks/*.parquet merged.parquet --force
```

- 最后一个位置参数为输出路径，格式由后缀决定；所有输入 schema 必须一致或可由 Arrow 安全统一。
- 拒绝输出路径与任一输入路径相同；全局 `--delimiter`、`--encoding`、`--sheet` 作用于全部输入。

</details>

<details>
<summary><strong>全局选项与输出模式（Global Options & Output Modes）</strong></summary>

| 选项 | 简写 | 说明 | 默认值 |
| --- | --- | --- | --- |
| `--version` | `-v` | 打印版本号（需放在子命令前：`parq --version`） | — |
| `--output` | `-o` | 输出模式：`rich` \| `plain` \| `json` | `rich` |
| `--delimiter` | `-d` | CSV/TSV 单字节 ASCII 分隔符（`.tsv` 自动用制表符） | `,` |
| `--encoding` | — | CSV/TSV 输入编码（如 `utf8`、`gbk`）；写出始终 UTF-8 | `utf8` |
| `--sheet` | — | XLSX 工作表名称或从 0 开始的序号（纯数字一律按序号处理） | 活动工作表 |
| `--help` | — | 显示帮助信息 | — |

| 输出模式 | 适用场景 |
| --- | --- |
| `rich` | 终端交互式阅读，非 UTF-8 Windows 终端自动降级标题样式 |
| `plain` | 低开销制表符分隔文本，便于 `awk` / `cut` 等 shell 管道处理 |
| `json` | 稳定结构化 JSON，适合程序与 CI 脚本消费 |

```bash
parq meta data.parquet --output json
parq --output plain stats data.csv
parq diff left.parquet right.parquet --key id --summary-only --output json
```

</details>

<details>
<summary><strong>大文件执行行为与内存说明（Large File Guarantees）</strong></summary>

- **Parquet**：元数据和总行数来自文件 footer；`head` 拿够请求行数即停（包括位于单个大 row group 内部）；`tail` 只读包含末尾行的 row group。
- **CSV / TSV**：PyArrow 按 1 MiB 块做类型推断；`tail` 单遍扫完仅保留末尾 Arrow batch 再切片；`split --record-count` 与 `convert` 单遍流式写出，进度条保持不确定状态。
- **XLSX**：`schema` 与短 `head` 仅采样前 1,000 行；`count`、`tail`、`stats`、`convert`、`split`、`merge`、`diff` 通过 `python-calamine` 完整解析选中工作表一次，遇到更宽的值自动扩列并复用行数据。
- **大文件 `diff`**：
  - 单侧超过 100,000 行时，按主键散列分区到临时 Parquet 文件，不将全量 key 驻留内存。
  - 在超过 100,000 行、单列严格递增非空整型主键且 schema 匹配的对齐 Parquet 快照上，`diff --summary-only` 直接在 Arrow 批次层完成对比，无需物化 Python 行或落盘临时分区。
- 如需对同一份大数据集反复执行查询、统计或对比，先用 `parq convert` 转为 Parquet 吞吐量最高。

</details>

<details>
<summary><strong>本地开发、测试与相关文档（Development & Docs）</strong></summary>

```bash
# 安装开发依赖（任选其一）
uv sync --extra dev
pip install -e ".[dev]"

# 运行 CLI、测试与代码检查
python -m parq --help
pytest -m "not performance"
pytest tests/test_performance.py -m performance -q -s
ruff check parq tests
pytest --cov=parq --cov-report=html
```

相关文档：

- [docs/QUICKSTART.md](docs/QUICKSTART.md) — 带引导的上手流程与测试数据生成
- [examples/README.md](examples/README.md) — 示例脚本与完整演示
- [docs/RELEASE.md](docs/RELEASE.md) — 版本发布与 PyPI 上传流程
- [CHANGELOG.md](CHANGELOG.md) — 版本变更记录

</details>

---

<div align="center">
  <sub>Licensed under <a href="LICENSE">MIT</a> &nbsp;·&nbsp; Built by <a href="https://github.com/Tendo33">Simon Sun (@Tendo33)</a></sub>
</div>
