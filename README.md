# PySpark Optimization Project
### SAP Data Analytics Course

---

## Project Overview

This project demonstrates **Apache PySpark performance optimization techniques** applied to a synthetic e-commerce dataset of 500,000 orders.

The pipeline implements the **Medallion Architecture** (Bronze → Silver → Gold) and compares an **unoptimized baseline** against an **optimized pipeline** using:

| Technique | What it does |
|---|---|
| **Parquet** | Columnar format enabling predicate & column pushdown |
| **persist() / cache()** | Avoid recomputation of DataFrames across multiple actions |
| **broadcast()** | Eliminate network shuffle for small dimension joins |
| **repartition()** | Pre-partition by join/group key to avoid shuffle |
| **Column Pruning** | Load only required columns from Parquet |
| **partitionBy()** | Partition output for fast downstream reads (partition pruning) |
| **Adaptive Query Execution (AQE)** | Spark 3.x automatic join/partition tuning |

---

## Project Structure

```
pyspark-optimization-project/
│
├── src/
│   ├── __init__.py
│   └── pipeline.py          ← Main script (run this)
│
├── data/                    ← Auto-created when you run the project
│   ├── raw/                 ← Bronze layer (Parquet source files)
│   ├── silver/              ← Silver layer (cleaned, cached)
│   └── gold/                ← Gold layer (enriched, partitioned output)
│
├── docs/
│   └── architecture.md      ← Medallion architecture explanation
│
├── scripts/
│   ├── run_windows.bat      ← One-click setup + run (Windows)
│   └── run_unix.sh          ← One-click setup + run (macOS/Linux)
│
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Prerequisites

| Requirement | Version | Notes |
|---|---|---|
| Python | 3.8+ | [python.org](https://python.org) |
| Java (JDK) | 11 | Required by PySpark |
| pip | any | Comes with Python |

> **No SAP HANA or cloud account needed.** Runs 100% locally.

---

## How to Run

### Windows (Extra Setup Required)

PySpark on Windows needs `winutils.exe`. Run these commands once:

```powershell
# Download winutils (one-time setup)
New-Item -ItemType Directory -Force -Path "C:\hadoop\bin"
Invoke-WebRequest -Uri "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe" -OutFile "C:\hadoop\bin\winutils.exe"
Invoke-WebRequest -Uri "https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll" -OutFile "C:\hadoop\bin\hadoop.dll"

# Set environment variables (run every new terminal session)
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "C:\hadoop\bin;" + $env:PATH
```

### Step 1 — Clone the repository
```bash
git clone https://github.com/Pranshu0013/pyspark-optimization-project.git
cd pyspark-optimization-project
```

### Step 2 — Create a virtual environment (recommended)
```bash
# Windows
python -m venv venv
venv\Scripts\activate

# macOS / Linux
python3 -m venv venv
source venv/bin/activate
```

### Step 3 — Install dependencies
```bash
pip install -r requirements.txt
```

### Step 4 — Run the project
```bash
python src/pipeline.py
```

Expected runtime: **2–5 minutes** on a typical laptop (varies by CPU/RAM).

---

## What You Will See

The script executes in 6 stages:

1. **Bronze layer** — 500K orders + 500 products + 1K customers generated and saved as Parquet
2. **Baseline pipeline** — unoptimized run with timings for 4 analytics actions
3. **Optimized pipeline** — same 4 actions with all optimizations applied
4. **Technique demos** — isolated demos of each optimization
5. **Comparison table** — side-by-side timing: Baseline vs Optimized
6. **Summary** — speedup percentage

### Sample Output
```
╔═════════════════════════════════════════════════════════════════╗
║       PERFORMANCE COMPARISON — BEFORE vs AFTER                 ║
╠═════════════════════════════════════════════════════════════════╣
║  Action 1 — Revenue by Category      xx.xxs       x.xxs  ║
║  Action 2 — Monthly Revenue          xx.xxs       x.xxs  ║
║  Action 3 — Top Customers            xx.xxs       x.xxs  ║
║  Action 4 — Count by Status          xx.xxs       x.xxs  ║
║  TOTAL Pipeline Time                 xx.xxs       x.xxs  ║
╠═════════════════════════════════════════════════════════════════╣
║  OVERALL SPEEDUP                                    ~60%+ ║
╚═════════════════════════════════════════════════════════════════╝
```

---

## Medallion Architecture

```
Raw Source Data
      │
      ▼
[BRONZE LAYER]  ← Parquet files (raw, immutable)
      │             • Predicate pushdown
      │             • Column pruning
      ▼
[SILVER LAYER]  ← Cleaned & cached in memory
      │             • Filtered (status = completed)
      │             • Repartitioned by category
      │             • persist(MEMORY_AND_DISK)
      ▼
[GOLD LAYER]    ← Enriched & partitioned for analytics
                    • Broadcast joins with dimensions
                    • gross_profit column added
                    • partitionBy("month") on write
```

---

## SAP Data Analytics Concepts Covered

- **Big Data Processing** — Apache Spark distributed engine
- **Data Modelling** — Star schema (Fact + Dimension tables)
- **ETL Pipeline Design** — Extract → Transform → Load (Bronze/Silver/Gold)
- **Query Optimization** — Partitioning, caching, join strategy selection
- **Performance Benchmarking** — Before vs After timing comparison
- **Storage Formats** — Parquet (columnar) vs CSV (row-based)

---

## Key Concepts

### Why Parquet instead of CSV?

CSV is a row-based format — reading one column means reading every row fully. Parquet is **columnar**: only requested columns are physically read from disk. This gives 3–10× faster reads for analytics workloads.

### Why broadcast() for dimension joins?

In a default Sort-Merge Join, both DataFrames are shuffled across the network — all rows with the same key go to the same machine. For small dimension tables (500 products, 1000 customers), broadcasting sends the entire table to every worker once, completely eliminating the shuffle.

### Why repartition(8, "category")?

When you `repartition(8, "category")`, Spark guarantees all rows for `"Electronics"` are in the same partition. When `groupBy("category")` runs later, it is a **local operation** — no network transfer needed.

### Why persist() matters?

Without caching, every `df.count()`, `df.show()`, or `df.groupBy()` re-runs the entire computation chain from the source Parquet file. With `persist(MEMORY_AND_DISK)`, the computed DataFrame is stored in RAM (or disk if RAM is full) and reused directly.

---

## Troubleshooting

| Problem | Solution |
|---|---|
| `JAVA_HOME not set` | Install JDK 11 and set `JAVA_HOME` environment variable |
| `PySpark not found` | Run `pip install pyspark` or `pip install -r requirements.txt` |
| Script hangs on Windows | Use PowerShell, not CMD; ensure Java is in PATH |
| `OutOfMemoryError` | Reduce `N_ORDERS` in `pipeline.py` from 500,000 to 100,000 |
| Permission denied on data/ | Run as Administrator (Windows) or check folder permissions |
| `winutils.exe` not found (Windows) | Follow the Windows setup steps above |

---

## Author

- **Name**: Pranshu Verma
- **Course**: SAP Data Analytics
- **Institution**: Kalinga Institute of Industrial Technologies (KIIT)

---

## License

MIT License — free to use for educational purposes.
