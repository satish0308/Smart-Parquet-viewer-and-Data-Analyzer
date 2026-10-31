# ⚡ Parquet Explorer Fast

> **Next-Generation High-Performance Data Lakehouse & Parquet Workbench**  
> *Engineered with Polars SIMD Vectorization, DuckDB Zero-Copy In-Process SQL, NiceGUI, and Plotly.*

[![Python](https://img.shields.io/badge/Python-3.10%20%7C%203.11%20%7C%203.12-blue.svg)](https://www.python.org/)
[![Polars](https://img.shields.io/badge/Polars-0.20+-blueviolet.svg)](https://pola.rs/)
[![DuckDB](https://img.shields.io/badge/DuckDB-0.10+-yellow.svg)](https://duckdb.org/)
[![NiceGUI](https://img.shields.io/badge/NiceGUI-2.0+-teal.svg)](https://nicegui.io/)
[![License](https://img.shields.io/badge/License-Apache--2.0-green.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/Tests-91%20Passed-brightgreen.svg)](tests/)

---

## 📖 Overview

**Parquet Explorer Fast** is an enterprise-grade, desktop-class web studio designed for data engineers, analysts, and data scientists to explore, query, audit, visualize, and export massive columnar datasets (Parquet, Arrow, CSV, TSV, Excel, JSON) with sub-second responsiveness.

Unlike traditional desktop spreadsheet apps or heavy BI platforms that crash on multi-gigabyte files, Parquet Explorer Fast leverages:
- **Zero-Copy DuckDB Query Engine**: Query disk-bound Parquet and CSV files up to hundreds of millions of rows without loading entire datasets into RAM.
- **Polars Multi-Threaded SIMD Engine**: Blazing-fast aggregations, profiling, and transformations running up to 100x faster than Pandas.
- **High-Performance AG Grid UI**: Virtualized DOM rendering capable of scrolling through millions of records with pinned columns, fast search, and interactive filtering.
- **Schema Union & Disparate Partition Ingestion**: Automatically reconcile schema drift, missing columns, and null-padding across multiple partition files into a unified dataset.

---

## 🌟 Key Features

### 1. 🗃️ Unified Dataset Hub & Catalog
- **Multi-Format Ingestion**: Native drag-and-drop support for `.parquet`, `.csv`, `.tsv`, `.xlsx`, `.xls`, `.xlsm`, `.json`, and `.arrow` / IPC files.
- **Multi-File Dataset Merging**: Select multiple partitioned Parquet or CSV files and automatically merge them into a single coherent virtual table.
- **Schema-Union Tolerance**: Robust handling of schema drift between partition files via DuckDB `union_by_name=True` and automated column alignment.
- **Lenient Parsing**: Strict-mode recovery and automatic null-padding for messy, uneven CSV and TSV files.
- **Multi-Sheet Excel Explorer**: View all workbook sheets with live sheet tabs and instant sheet switching.
- **Catalog Persistence**: Saved session catalog preserved in `.dataset_catalog.json` across server restarts.

### 2. ⚡ High-Performance Data Explorer (Virtual AG Grid)
- **Virtual Scrolling**: Smooth 60fps scrolling through datasets of any size with low memory footprint.
- **Column Pinning & Reordering**: Pin key identifiers to the left or right while scrolling wide tables (hundreds of columns).
- **Live Search & Filter**: Instant column search bar and dropdown column filters for rapid navigation.
- **Formula Bar & Quick Statistics**: Instant cell inspection, column selection, row counts, and summary statistics.
- **Clipboard Operations**: One-click copy of selected cells or tables to TSV, CSV, or Markdown.

### 3. 🔬 Column Profiler & Distribution Analyzer
- **Multi-Threaded SIMD Profiling**: Instant statistics computed across millions of values in parallel.
- **Comprehensive Metrics**: Null count & percentage, unique distinct values, mean, standard deviation, quartiles (Q1, Median, Q3), skewness, and kurtosis.
- **String Hygiene**: Detection of empty strings, leading/trailing whitespace, min/max string length.
- **Top / Bottom Frequency Distributions**: Ranked most frequent and least frequent values.
- **Lazy Fallback Sampling**: Profiles column subsets on-demand directly via DuckDB for datasets exceeding RAM limits.

### 4. 🩺 Automated Data Quality & Health Scorecard
- **5-Dimensional Health Audit**:
  - **Completeness**: Null rates, missing value ratios, and empty text cells.
  - **Uniqueness**: Primary key candidate detection and duplicate rate calculation.
  - **Consistency**: Type stability and format compliance.
  - **String Hygiene**: Hidden whitespace, casing inconsistencies, and encoding issues.
  - **Storage Efficiency**: Dictionary encoding compressibility and column selectivity.
- **Letter Grade Rating**: Overall quality score (0–100) and grade assignment (A+ to F).
- **Drilldown SQL Generation**: Auto-generated DuckDB SQL queries to isolate and inspect problematic records.

### 5. 💻 Interactive SQL Studio
- **Full DuckDB Engine**: Execute complex ANSI SQL, CTEs, Window Functions, and joins across all loaded datasets.
- **Monaco Code Editor**: Syntax highlighting, auto-complete, and multi-line SQL formatting.
- **Streaming Execution**: Safely execute queries returning millions of rows without locking the server.
- **Query Plan Visualizer**: Inspect query cost and execution bottlenecks using `EXPLAIN` and `EXPLAIN ANALYZE`.
- **History & Snippets**: One-click access to previously executed queries and query templates.

### 6. 📊 Visualizations & Analytics Studio
- **Plotly High-Speed Charts**:
  - Bar Charts, Line Charts, and Area Charts.
  - Scatter Plots with dynamic sizing and color dimensions.
  - Histograms and Box Plots for statistical distribution.
  - Heatmaps, Pie Charts, and Treemaps.
- **Interactive Controls**: Axis swapping, color palette selection (Indigo, Emerald, Viridis, Plasma, Turbo), and customizable grid styling.
- **Dark & Light Mode**: Seamless theme adaptation.

### 7. 🔍 Schema & Row Group Inspector
- **Parquet Internal Metadata**: Compression codec (Snappy, Zstandard, Gzip), Parquet format version, and creator metadata.
- **Column Schema Breakdown**: Physical vs. logical types, nullability, and encodings.
- **Row Group Inspector**: Number of row groups, rows per group, uncompressed vs. compressed byte sizes, and column chunk statistics.

### 8. 📤 Smart Data Exporter
- **Format Options**:
  - **Parquet**: Fast compressed column storage with configurable compression (`snappy`, `zstd`, `gzip`, `uncompressed`).
  - **Excel (`.xlsx`)**: Formatted multi-sheet exports with styled headers.
  - **CSV / TSV**: Streaming delimited text exports with custom delimiters and quoting.
  - **JSON & Arrow IPC**: Modern format support for downstream data pipelines.
- **Flexible Row Slicing**: Export all rows, first N rows, last N rows, or random representative samples.

### 9. 🛠️ Visual Data Wrangling & Pipeline Studio
- **Interactive Transformation Pipeline**: Sequential GUI steps to Rename, Cast Data Type, Drop Columns, Fill Nulls, Trim Whitespace, and Replace Values.
- **Polars Formula Builder**: High-performance calculated columns using native Polars expressions (e.g., `col('A') * 0.1`) with live preview.
- **Multi-Target Code Export**: Generate executable Python (Polars), ANSI SQL Common Table Expressions (CTEs), and dbt models with `{{ ref(...) }}` lineage.
- **Save as New Table**: Instantly materialize transformed datasets directly into DuckDB and the catalog.

### 10. ⚖️ Dataset Comparison & Snapshot Diff Studio
- **Schema Drift Detection**: Side-by-side comparison of matching columns, mismatched types, and missing fields between two dataset versions.
- **Key-Level Mutation Breakdown**: Accurately counts added records, deleted records, and changed cells with automated key detection.
- **Sample Cell Changes & Drilldown SQL**: Preview modified values (old vs. new) and copy DuckDB drilldown queries.

### 11. 🛡️ PII Detection & Privacy Masking Studio
- **Automated Scanning**: High-speed regex and Luhn algorithm pattern detection for sensitive emails, phone numbers, credit card numbers, SSNs, and IP addresses.
- **Privacy Risk Scoring**: Categorizes datasets into Risk Levels (`CRITICAL`, `HIGH`, `MEDIUM`, `CLEAN`).
- **One-Click Tokenization**: Mask sensitive data via Asterisk Redaction, SHA-256 Cryptographic Hashes (join-safe), Partial Last-4 Masking, or Nullification to create sanitized tables.

### 12. 🗺️ Geospatial Mapping & Time-Series Studio
- **Interactive Maps**: Auto-detects latitude/longitude coordinate pairs and renders interactive Plotly maps with color scaling.
- **Time-Series Rollups & Anomaly Detection**: Resample metrics by hour, day, week, month, quarter, or year with moving averages, Bollinger-style confidence envelopes, and statistical anomaly detection.

### 13. ⚡ Engine Scale Manager & Arrow Flight RPC Server
- **DuckDB Spill-to-Disk RAM Manager**: Set memory ceilings (1GB, 2GB, 4GB, 8GB, 16GB, or uncapped) and temporary disk spill directories to query 100GB+ files on laptops.
- **Apache Arrow Flight Server**: Background gRPC server streaming tables via zero-copy Arrow Flight into external Jupyter Notebooks, Polars, and BI tools.

---

## 🏗️ Architecture & Tech Stack

```mermaid
flowchart TD
    subgraph UI ["User Interface Layer (NiceGUI + AG Grid + Plotly)"]
        UI_Nav["Sidebar & Navigation Hub"]
        UI_Grid["AG Grid (Virtual Scrolling)"]
        UI_SQL["Monaco SQL Studio"]
        UI_Viz["Plotly Chart Studio"]
        UI_Prof["Column Profiler & Quality Studio"]
    end

    subgraph Service ["Service & Session Orchestration"]
        App["DataStudioApp (main.py)"]
        Session["SessionManager & FileService"]
        Catalog[".dataset_catalog.json"]
    end

    subgraph Engines ["High-Performance Compute Engines"]
        DuckDB["DuckDB In-Process Engine\n(Zero-Copy Views & SQL Execution)"]
        Polars["Polars SIMD Vector Engine\n(Fast Transforms & Aggregations)"]
        PyArrow["PyArrow Engine\n(Parquet Low-Level Metadata & IO)"]
    end

    subgraph Storage ["Data Sources"]
        Files["Local Files (Parquet, CSV, Excel, Arrow)"]
        MultiFiles["Multi-File Partition Sets"]
    end

    UI --> App
    App --> Session
    Session --> Catalog
    App --> DuckDB
    App --> Polars
    App --> PyArrow
    DuckDB --> Files
    DuckDB --> MultiFiles
    Polars --> Files
```

---

## 🚀 Quickstart

### Prerequisites
- Python 3.10, 3.11, or 3.12
- Linux (Ubuntu/Debian, WSL2), macOS, or Windows

### Option 1: Conda Environment (Recommended)

```bash
# Clone the repository
git clone https://github.com/your-org/parquet-explorer-fast.git
cd parquet-explorer-fast

# Create and activate environment
conda env create -f environment.yml
conda activate parquet-fast

# Start the application
bash start.sh
```

### Option 2: Standard Python `venv`

```bash
python3 -m venv venv
source venv/bin/activate

pip install -r requirements.txt
python main.py
```

Open your browser at **[http://localhost:8080](http://localhost:8080)**.

### Option 3: Docker Container

```bash
docker build -t parquet-explorer-fast .
docker run -p 8080:8080 -v /path/to/my/data:/data parquet-explorer-fast
```

---

## 🧪 Running Tests

The test suite contains 91+ comprehensive unit and integration tests covering transformation pipelines, dataset diffing, PII masking, geospatial maps, multi-file merging, schema union tolerance, profiling, and UI flows.

```bash
# Run complete test suite
pytest tests/

# Run specific feature tests
pytest tests/test_new_studios.py
pytest tests/test_excel_plus.py
pytest tests/test_multi_file.py
pytest tests/test_large_file_and_views.py
```

---

## 📂 Project Structure

```
parquet-explorer-fast/
├── core/
│   ├── engine.py           # Polars lazy loading & PyArrow metadata extraction
│   ├── query.py            # DuckDB SQL engine with zero-copy table & file view registration
│   ├── profiler.py         # SIMD multi-threaded column statistics & distribution calculations
│   ├── quality.py          # Data quality audit & health scorecard engine
│   ├── viz.py              # Plotly chart generation, axes aggregation, & color theming
│   ├── export.py           # Multi-format streaming data exporter
│   ├── wrangler.py         # Visual transformation pipeline, formula builder, & code export
│   ├── diff.py             # Dataset comparison, schema drift, & row mutation diffing
│   ├── governance.py       # PII detection & vectorized privacy masking engine
│   └── geo_timeseries.py   # Geospatial map rendering & time-series decomposition
├── services/
│   ├── file_service.py     # File validation, format detection, & temporary storage
│   ├── flight_server.py    # Apache Arrow Flight RPC server & DuckDB RAM Spill Manager
│   └── session.py          # Active session management & dataset state tracking
├── ui/
│   └── styles.py           # CSS theme variables, badge styling, & dark-mode styling
├── tests/                  # Pytest test suite (91+ automated test cases)
├── config.py               # Application configuration constants & server parameters
├── Dockerfile              # Container deployment image
├── environment.yml         # Conda environment definition
├── requirements.txt        # Python package dependencies
├── start.sh                # Auto-environment startup script
└── main.py                 # Core NiceGUI application, page containers, and event bus
```

---

## 🔮 Roadmap: New Features Which Can Be Added

Here is a curated, prioritized list of high-value capabilities and architectural enhancements that can be added to **Parquet Explorer Fast**:

### 1. ☁️ Cloud & Remote Object Storage Connectors
- **S3 / GCS / Azure Blob Storage Direct Streaming**: Query cloud object storage buckets (`s3://`, `gcs://`, `abfs://`) directly using DuckDB's HTTPFS extension with zero local file downloads.
- **Hugging Face & Kaggle Dataset Explorer**: Load public Parquet datasets directly by pasting a Hugging Face Hub dataset URL (`hf://datasets/...`).
- **Open Table Formats Support**: Native reader support for **Delta Lake** (`delta-rs`), **Apache Iceberg**, and **Apache Hudi** with time-travel snapshots.

### 2. 🤖 AI Data Copilot & Text-to-SQL Assistant
- **Natural Language Querying (Text-to-SQL)**: Generate complex DuckDB SQL queries from conversational prompts using local LLMs (Ollama / Llama 3) or API models (Claude / OpenAI / Gemini).
- **Automated Data Insights & Anomaly Narration**: One-click "Explain this Dataset" button that generates executive summaries of outliers, seasonal trends, and correlations.
- **Natural Language Chart Generation**: Ask *"Show me monthly sales by region as a stacked bar chart"* to automatically configure and render Plotly charts.

### 3. 🛠️ Visual Data Wrangling & Pipeline Builder
- **No-Code Data Transformation**: Drag-and-drop transformation steps (Rename, Filter, Cast Type, Trim Whitespace, One-Hot Encode, Replace Values, Fill Nulls).
- **Recipe / Pipeline Export**: Export graphical transformations directly into reproducible Python (`polars`), SQL, or `dbt` models.
- **Calculated Columns & Expressions**: Visual expression builder supporting Polars syntax (e.g., `pl.col('A') / pl.col('B')`) with live preview.

### 4. 🗺️ GeoParquet & Spatial Analytics
- **GeoParquet Native Support**: Detect geometries (WKB, WKT, GeoJSON) and render interactive geospatial maps using MapLibre or Kepler.gl.
- **Spatial DuckDB Pushdowns**: Execute point-in-polygon queries, bounding-box filters, and distance calculations via DuckDB's spatial extension.

### 5. 📈 Advanced Time-Series Studio
- **Automated Resampling & Windowing**: Daily/Weekly/Monthly aggregation rollups with moving averages and exponentially weighted moving averages (EWMA).
- **Time-Series Decomposition**: Visual decomposition of trend, seasonality, and residual components.
- **Anomaly Detection**: Dynamic Bollinger Bands and Z-score thresholding for time-stamped datasets.

### 6. ⚖️ Dataset Diffing & Schema Evolution Tracking
- **Dataset Comparison (Diff Tool)**: Compare two snapshots of a dataset (e.g., yesterday vs. today) to highlight added/removed/modified rows and column drift.
- **Schema Evolution Timeline**: Visual timeline showing how column schemas and types evolved across file versions.

### 7. 🔒 Enterprise Security & Governance
- **Column-Level Data Masking & PII Redaction**: Automatic detection and hashing of emails, phone numbers, credit card numbers, and SSNs.
- **Role-Based Access & Authentication**: Lightweight OAuth2 / OIDC authentication (Google, Okta, GitHub, Azure AD) for team deployments.
- **Read-Only / Sandboxed Mode**: Safe mode disabling arbitrary SQL write expressions (`INSTALL`, `COPY ... TO ...`) for public or shared viewers.

### 8. ⚡ Engine & Performance Scaling
- **DuckDB Out-of-Core Memory Manager**: User-configurable RAM limit slider with automatic spill-to-disk thresholds for handling 100GB+ datasets on laptops.
- **Apache Arrow Flight Server**: Expose loaded datasets over high-speed Arrow Flight RPC for zero-copy streaming into Jupyter Notebooks, BI tools, or R scripts.
- **WebAssembly / Client-Side Engine Option**: Optional DuckDB-Wasm execution directly inside the browser for zero-server deployments.

---

## 🤝 Contributing

Contributions, issues, and feature requests are welcome!  
Feel free to open an issue or submit a pull request:

1. Fork the Project.
2. Create your Feature Branch (`git checkout -b feature/AmazingFeature`).
3. Commit your Changes (`git commit -m 'feat: Add AmazingFeature'`).
4. Run tests to ensure 100% pass rate (`pytest tests/`).
5. Push to the Branch (`git push origin feature/AmazingFeature`).
6. Open a Pull Request.

---

## 📄 License

Distributed under the Apache 2.0 License. See `LICENSE` for more information.
