# Chicago Food Inspections: Spark Lakehouse Pipeline

**Author:** Matthew Nader (202300103)  
**Stack:** PySpark 3.5.5, Delta Lake 3.3.3, Java 21, Python 3

End-to-end medallion lakehouse pipeline (`CSV -> Parquet -> Bronze Delta -> Silver Delta -> Gold Delta`) analyzing the City of Chicago Food Inspections dataset, built and benchmarked on Google Colab.

## Dataset

- **Source:** [City of Chicago Food Inspections (`4ijn-s7e5`)](https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5)
- **CSV Export URL:** `https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD`
- **Snapshot Recorded:** `2026-12-18 15:54:40 UTC` (320,100 rows, `2010-01-04` to `2026-12-17`, 341.71 MB raw CSV)

Raw CSV files, Parquet outputs, and Delta Lake tables are excluded from this repository via `.gitignore`.

## Repository Structure

```text
chicago-food-lakehouse/
├── src/
│   └── pipeline.py      # Full PySpark & Delta Lake pipeline, benchmarks, and plot generation
├── report/
│   ├── main.tex         # Overleaf LaTeX source (XeLaTeX + Roboto)
│   ├── report.pdf       # Compiled PDF report
│   └── plots/           # Generated PNG charts
├── requirements.txt
├── .gitignore
└── README.md

```

## How to Run

### Option 1: Local (Java 11, 17, or 21 + Python 3.9+)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 src/pipeline.py

```

The script downloads the CSV into `./data/raw/`, writes Parquet and Delta tables into `./data/`, runs all benchmarks and Delta ACID demos, verifies incremental idempotency, and saves plots into `./report/plots/`.

### Option 2: Google Colab

```bash
!pip install -q -r requirements.txt
!PIPELINE_DIR=/content/data PLOTS_DIR=/content/plots python3 src/pipeline.py

```

## Key Results Summary

* **Storage:** Partitioned Parquet reduced raw CSV (341.71 MB) to **57.96 MB** with Zstd (5.90×), 64.38 MB with Gzip (5.31×), and 110.42 MB with Snappy (3.09×).
* **Query Speedup:** Partitioned Parquet ran **6.1×–14.9× faster** than raw CSV across analytical queries.
* **Caching:** Reusing the cached Silver DataFrame across a 3-query suite improved runtime from 3.2006 s to **0.6357 s** (5.03×).
* **Data Quality & Idempotency:** All 320,100 rows passed validation (0 quarantined, 0 duplicates); rerunning Batch 2 via Delta `MERGE` produced 0 duplicate `inspection_id` keys.

## Compiling the Report

Upload `report/` (`main.tex` and `plots/`) to Overleaf, set **Menu -> Compiler** to **XeLaTeX**, and compile.
