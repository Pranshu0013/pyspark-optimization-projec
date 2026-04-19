# Medallion Architecture — Technical Notes

## What is the Medallion Architecture?

The Medallion (Bronze/Silver/Gold) architecture is a data design pattern used in modern data lakehouses. It organises data into three progressively refined layers.

---

## Layer Breakdown

### Bronze Layer (Raw)
- **What**: Exact copy of source data, written to Parquet
- **Why Parquet**: Enables columnar reads, predicate pushdown, and compression
- **In this project**: `orders` (500K rows), `products` (500 rows), `customers` (1K rows)
- **Location**: `data/raw/`
- **Immutability**: Bronze data is never modified — only appended or overwritten wholesale

### Silver Layer (Cleaned)
- **What**: Filtered, type-corrected, enriched data ready for analytics
- **Transformations applied**:
  - Filter: `status == "completed"` and `total_amount > 0`
  - New column: `revenue = quantity × unit_price`
  - Repartition by `category` (8 partitions) for shuffle-free aggregations
- **Caching**: `persist(MEMORY_AND_DISK)` — stays in RAM across all downstream actions
- **Location**: `data/silver/`

### Gold Layer (Analytics-Ready)
- **What**: Business-level fact table enriched with dimension attributes
- **Joins applied**:
  - `broadcast(products)` → zero shuffle, products replicated to all workers
  - `broadcast(customers)` → zero shuffle, customers replicated to all workers
- **New columns**: `gross_profit = (unit_price - cost_price) × quantity`
- **Output**: `partitionBy("month")` — enables month-level reads to skip 11/12 folders
- **Location**: `data/gold/fact_orders/`

---

## Data Model (Star Schema)

```
           ┌─────────────────┐
           │   products_df   │
           │  (DIMENSION)    │
           │  500 rows       │
           └────────┬────────┘
                    │ broadcast join (no shuffle)
                    │
┌────────────────────▼──────────────────────────┐
│                  orders_df                     │
│              (FACT TABLE)                      │
│              500,000 rows                      │
│  order_id, customer_id, product_id,            │
│  order_date, month, category,                  │
│  quantity, unit_price, total_amount, status    │
└────────────────────┬──────────────────────────┘
                    │ broadcast join (no shuffle)
                    │
           ┌────────▼────────┐
           │  customers_df   │
           │  (DIMENSION)    │
           │  1,000 rows     │
           └─────────────────┘
```

---

## Optimization Techniques Reference

### 1. Parquet (Columnar Storage)
```python
# CSV reads every column even if only 2 are needed
df = spark.read.csv("/data/orders")

# Parquet physically reads ONLY requested columns
df = spark.read.parquet("/data/orders").select("order_id", "total_amount")
```

### 2. Column Pruning
```python
# Loads all 11 columns
raw = spark.read.parquet(PARQUET_ORDERS)

# Loads only 5 columns from disk
orders_pruned = spark.read.parquet(PARQUET_ORDERS).select(
    "order_id", "customer_id", "total_amount", "status", "category"
)
```

### 3. persist() / cache()
```python
# Re-computed from disk for EVERY action
df = spark.read.parquet(...).filter(...).join(...)
df.count()   # full computation
df.show()    # full computation again!

# Computed once, reused N times
df.persist(StorageLevel.MEMORY_AND_DISK)
df.count()   # triggers computation + stores in RAM
df.show()    # reads from RAM
df.unpersist()  # release when done
```

### 4. Broadcast Join
```python
# Sort-Merge Join — shuffles BOTH large_df AND small_df
large_df.join(small_df, on="product_id")

# Broadcast Join — small_df sent to every worker, NO shuffle of large_df
large_df.join(F.broadcast(small_df), on="product_id")
```

### 5. repartition() vs coalesce()
```python
# repartition(n) — full shuffle, use to INCREASE partitions or change key
df.repartition(16, "category")   # expensive but even distribution

# coalesce(n) — no shuffle, use to DECREASE partitions (e.g. before write)
df.coalesce(4)                   # cheap, reduces small files on output
```

### 6. partitionBy() on Write
```python
# Single Parquet file — reading January = scan entire file
df.write.parquet("/output")

# Separate folder per month — reading January = only month=1/ folder opened
df.write.partitionBy("month").parquet("/output")
# Result: /output/month=1/, /output/month=2/, ..., /output/month=12/
```

### 7. Adaptive Query Execution (AQE)
```python
spark = SparkSession.builder \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .getOrCreate()
# Spark auto-tunes join strategy and partition count at runtime
```
