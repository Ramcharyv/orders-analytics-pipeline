[README.md](https://github.com/user-attachments/files/26345977/README.md)
# Orders Analytics Pipeline

An end-to-end data engineering pipeline built with PySpark and Databricks that ingests real-time orders data from a REST API, applies production-grade transformations, and stores optimized output in Unity Catalog — with incremental loading and small files optimization benchmarked.

---

## Architecture

```
DummyJSON REST API
        │
        ▼
  Ingestion Layer
  (Python requests)
        │
        ▼
  PySpark Transformations
  - Explode nested JSON
  - Schema enforcement & casting
  - Watermark-based filtering
        │
        ▼
  Unity Catalog (Databricks)
  - orders_full
  - orders_incremental
  - orders_simulated_good
```

---

## Tech Stack

| Layer | Tool |
|---|---|
| Compute | Databricks (Serverless) |
| Processing | PySpark |
| Storage | Unity Catalog |
| Orchestration | Manual / Notebook-based |
| Language | Python 3 |
| Data Source | DummyJSON API |

---

## Features

### 1. Nested JSON Flattening
The API returns orders with products as a nested array of maps. The pipeline uses `explode()` to flatten each product into its own row, then extracts and casts all fields from `map<string,string>` to their correct types.

```python
df_exploded = df_raw.select(
    col("id").alias("cart_id"),
    col("userId"),
    explode(col("products")).alias("product")
)
```

### 2. Small Files Optimization
Writing unoptimized Spark output creates many small files, causing excessive S3 API calls and slow downstream reads. The pipeline uses `coalesce(1)` before writing to produce a single optimized file.

**Benchmark:**

| | Unoptimized | Optimized |
|---|---|---|
| Files written | 20 | 1 |
| Avg file size | 12.1 KB | 107.08 KB |
| Write time | 18.63s | 13.36s |
| Improvement | — | **28% faster** |

```python
# Bad - many small files
df.write.mode("overwrite").saveAsTable("orders_bad")

# Good - coalesce before write
df.coalesce(1).write.mode("overwrite").saveAsTable("orders_good")
```

### 3. Watermark-Based Incremental Load
Instead of reprocessing the full dataset on every run, the pipeline filters only new records using a watermark timestamp — the `created_at` value from the last successful run.

**Result:**
- Total records: 121
- Records skipped (already processed): 57
- Records processed (new only): 64
- **Data processed reduced by ~47%**

```python
# Filter only new records since last run
df_incremental = df_with_timestamps.filter(
    col("created_at") > lit(last_run_time).cast("timestamp")
)

# Update watermark for next run
new_watermark = df_incremental.select(spark_max("created_at")).collect()[0][0]
```

---

## Pipeline Notebooks

| Notebook | Description |
|---|---|
| `01_ingestion_raw` | API call, raw JSON load into Spark DataFrame |
| `02_transformation` | Explode, flatten, schema enforcement |
| `03_storage` | Write to Unity Catalog with optimization |
| `04_incremental` | Watermark logic, incremental filter, watermark update |

---

## Key Learnings & Challenges

**Challenge 1 — API Blocking**
The initial API (FakeStoreAPI) was blocked by Cloudflare on Databricks serverless outbound requests (403 response). Diagnosed via `response.text` inspection and switched to DummyJSON which supports programmatic access.

**Challenge 2 — Nested Schema**
API products came as `array<map<string,string>>` — all values were strings regardless of actual type. Required explicit extraction and casting of every field.

**Challenge 3 — DBFS Restrictions**
Databricks Serverless compute restricts direct DBFS writes. Adapted pipeline to use Unity Catalog tables instead, which also provides better governance.

**Challenge 4 — Small Files**
Default Spark partitioning creates many small files at low data volumes. Benchmarked the problem explicitly and applied `coalesce(1)` for a 28% write time improvement.

---

## How to Run

1. Create a free account at [Databricks Community Edition](https://community.cloud.databricks.com)
2. Import the notebooks from this repository
3. Run notebooks in order: `01` → `02` → `03` → `04`
4. All tables will be created in the `default` catalog

---

## Future Improvements

- [ ] Add Apache Airflow DAG for scheduling
- [ ] Implement Delta Lake for ACID transactions and time travel
- [ ] Add data quality checks using Great Expectations
- [ ] Expand to handle API pagination for larger datasets
- [ ] Add monitoring and alerting on pipeline failures

---

## Author

**Ram** — Senior Data Engineer  
Stack: PySpark · Databricks · AWS Glue · Airflow · Snowflake · Delta Lake
