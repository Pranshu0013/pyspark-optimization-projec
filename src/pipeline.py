"""
PySpark Data Analytics Optimization Project
Demonstrates: Partitioning, Caching, Broadcast Joins, Parquet
Course: SAP Data Analytics
Usage:  python src/pipeline.py
"""

import os
import sys
import time
import shutil

BASE_DIR   = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR   = os.path.join(BASE_DIR, "data")
RAW_DIR    = os.path.join(DATA_DIR, "raw")
SILVER_DIR = os.path.join(DATA_DIR, "silver")
GOLD_DIR   = os.path.join(DATA_DIR, "gold")
TMP_DIR    = os.path.join(DATA_DIR, "spark_tmp")


def to_spark_path(path):
    """Convert Windows backslash paths to forward slashes for Spark."""
    return path.replace("\\", "/")


def setup_windows_env():
    """Auto-detect Java 11 and configure environment variables before Spark starts."""
    java_home = os.environ.get("JAVA_HOME", "")

    search_roots = [
        r"C:\Program Files\Eclipse Adoptium",
        r"C:\Program Files\Java",
        r"C:\Program Files\Microsoft",
        r"C:\Program Files\Amazon Corretto",
    ]

    found = False
    if java_home and os.path.isfile(os.path.join(java_home, "bin", "java.exe")):
        found = True
        print(f"  ✅ JAVA_HOME already set: {java_home}")
    else:
        print("  🔍 Searching for Java 11 ...")
        for root in search_roots:
            if not os.path.isdir(root):
                continue
            for folder in sorted(os.listdir(root)):
                full = os.path.join(root, folder)
                java_exe = os.path.join(full, "bin", "java.exe")
                if os.path.isfile(java_exe) and "11" in folder:
                    java_home = full
                    found = True
                    print(f"  ✅ Found Java 11: {java_home}")
                    break
            if found:
                break

    if not found:
        print("\n❌ ERROR: Java 11 not found!")
        print("   Install from: https://adoptium.net/temurin/releases/")
        print("   Select: Version=11, OS=Windows, Architecture=x64, Package=.msi")
        sys.exit(1)

    os.environ["JAVA_HOME"] = java_home
    os.environ["PATH"] = os.path.join(java_home, "bin") + os.pathsep + os.environ.get("PATH", "")

    hadoop_bin = os.path.join(DATA_DIR, "hadoop_dummy", "bin")
    os.makedirs(hadoop_bin, exist_ok=True)
    hadoop_home = os.path.dirname(hadoop_bin)
    os.environ["HADOOP_HOME"]     = hadoop_home
    os.environ["hadoop.home.dir"] = hadoop_home

    os.environ["PYSPARK_PYTHON"]        = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


PARQUET_ORDERS    = to_spark_path(os.path.join(RAW_DIR,    "parquet_orders"))
PARQUET_PRODUCTS  = to_spark_path(os.path.join(RAW_DIR,    "parquet_products"))
PARQUET_CUSTOMERS = to_spark_path(os.path.join(RAW_DIR,    "parquet_customers"))
SILVER_ORDERS     = to_spark_path(os.path.join(SILVER_DIR, "orders_silver"))
GOLD_FACT         = to_spark_path(os.path.join(GOLD_DIR,   "fact_orders"))

setup_windows_env()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


def clean_output_dirs():
    """Remove and recreate output directories for a fresh run."""
    import stat

    def force_remove(func, path, exc_info):
        try:
            os.chmod(path, stat.S_IWRITE)
            func(path)
        except Exception:
            pass

    for path in [RAW_DIR, SILVER_DIR, GOLD_DIR, TMP_DIR]:
        if os.path.exists(path):
            for attempt in range(3):
                try:
                    shutil.rmtree(path, onexc=force_remove)
                    break
                except Exception:
                    time.sleep(1)
        os.makedirs(path, exist_ok=True)
    print("  ✅ Output directories ready")


def create_spark():
    """Create and configure a local SparkSession with optimizations enabled."""
    spark = (
        SparkSession.builder
        .appName("SAP_DataAnalytics_PySpark_Optimization")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .config("spark.local.dir", to_spark_path(TMP_DIR))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.extraJavaOptions",
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
                "--add-opens=java.base/java.nio=ALL-UNNAMED "
                "--add-opens=java.base/java.lang=ALL-UNNAMED "
                "--add-opens=java.base/java.util=ALL-UNNAMED "
                "--add-opens=java.base/javax.security.auth=ALL-UNNAMED")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def generate_dataset(spark):
    """Generate synthetic e-commerce dataset (Bronze layer)."""
    N_ORDERS    = 500_000
    N_PRODUCTS  = 500
    N_CUSTOMERS = 1_000
    CATEGORIES  = ["Electronics", "Fashion", "Home", "Books", "Sports", "Grocery"]
    STATUSES    = ["completed", "cancelled", "returned", "pending"]
    TIERS       = ["Bronze", "Silver", "Gold", "Platinum"]

    print("\n📦  [BRONZE] Generating synthetic e-commerce dataset ...")

    orders_df = (
        spark.range(N_ORDERS)
        .withColumn("order_id",     F.concat(F.lit("ORD-"), F.col("id").cast("string")))
        .withColumn("customer_id",  (F.rand(seed=42) * N_CUSTOMERS).cast("long"))
        .withColumn("product_id",   (F.rand(seed=7)  * N_PRODUCTS).cast("long"))
        .withColumn("order_date",
            F.date_add(F.lit("2023-01-01"), (F.rand(seed=1) * 364).cast("int")))
        .withColumn("year",  F.lit(2023))
        .withColumn("month", F.month("order_date"))
        .withColumn("category",
            F.element_at(F.array([F.lit(c) for c in CATEGORIES]),
                         (F.rand(seed=3) * 6 + 1).cast("int")))
        .withColumn("quantity",     (F.rand(seed=5) * 9 + 1).cast("int"))
        .withColumn("unit_price",   F.round(F.rand(seed=8) * 490 + 10, 2))
        .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("status",
            F.element_at(F.array([F.lit(s) for s in STATUSES]),
                         (F.rand(seed=9) * 4 + 1).cast("int")))
        .drop("id")
    )

    products_df = (
        spark.range(N_PRODUCTS)
        .withColumn("product_id",   F.col("id").cast("long"))
        .withColumn("product_name", F.concat(F.lit("Product_"), F.col("id")))
        .withColumn("brand",
            F.element_at(F.array([F.lit(b) for b in ["Samsung","Apple","Nike","Sony","LG"]]),
                         (F.rand(seed=2) * 5 + 1).cast("int")))
        .withColumn("cost_price", F.round(F.rand(seed=4) * 200 + 5, 2))
        .withColumn("is_active",  (F.rand(seed=6) > 0.1).cast("boolean"))
        .drop("id")
    )

    customers_df = (
        spark.range(N_CUSTOMERS)
        .withColumn("customer_id",   F.col("id").cast("long"))
        .withColumn("customer_name", F.concat(F.lit("Customer_"), F.col("id")))
        .withColumn("customer_tier",
            F.element_at(F.array([F.lit(t) for t in TIERS]),
                         (F.rand(seed=11) * 4 + 1).cast("int")))
        .withColumn("is_premium", (F.rand(seed=13) > 0.7).cast("boolean"))
        .drop("id")
    )

    orders_df.write.mode("ignore").parquet(PARQUET_ORDERS)
    products_df.write.mode("ignore").parquet(PARQUET_PRODUCTS)
    customers_df.write.mode("ignore").parquet(PARQUET_CUSTOMERS)

    print(f"  ✅  orders    : {N_ORDERS:,} records")
    print(f"  ✅  products  : {N_PRODUCTS:,} records")
    print(f"  ✅  customers : {N_CUSTOMERS:,} records")


def run_baseline(spark):
    """Run unoptimized baseline pipeline and time each analytics action."""
    print("\n" + "=" * 60)
    print("  ❌  BASELINE (UNOPTIMIZED) PIPELINE")
    print("=" * 60)
    t0 = time.time()

    raw_orders    = spark.read.parquet(PARQUET_ORDERS)
    raw_products  = spark.read.parquet(PARQUET_PRODUCTS)
    raw_customers = spark.read.parquet(PARQUET_CUSTOMERS)

    orders_clean  = (raw_orders
                     .filter(F.col("status") == "completed")
                     .filter(F.col("total_amount") > 0))
    enriched      = orders_clean.join(raw_products,  on="product_id",  how="left")
    enriched_full = enriched.join(raw_customers, on="customer_id", how="left")

    times = {}

    t = time.time()
    (enriched_full.groupBy("category")
        .agg(F.sum("total_amount").alias("total_revenue"),
             F.count("order_id").alias("order_count"),
             F.avg("total_amount").alias("avg_order_value"))
        .orderBy(F.desc("total_revenue")).show(truncate=False))
    times["a1"] = time.time() - t
    print(f"  ⏱  Action 1 (Revenue by Category) : {times['a1']:.2f}s")

    t = time.time()
    (enriched_full.groupBy("month")
        .agg(F.sum("total_amount").alias("monthly_revenue"))
        .orderBy("month").show(truncate=False))
    times["a2"] = time.time() - t
    print(f"  ⏱  Action 2 (Monthly Revenue)      : {times['a2']:.2f}s")

    t = time.time()
    (enriched_full.groupBy("customer_id", "customer_tier")
        .agg(F.sum("total_amount").alias("total_spend"))
        .orderBy(F.desc("total_spend")).limit(10).show(truncate=False))
    times["a3"] = time.time() - t
    print(f"  ⏱  Action 3 (Top Customers)        : {times['a3']:.2f}s")

    t = time.time()
    raw_orders.groupBy("status").count().show()
    times["a4"] = time.time() - t
    print(f"  ⏱  Action 4 (Count by Status)      : {times['a4']:.2f}s")

    total = time.time() - t0
    print(f"\n  ❌  BASELINE TOTAL : {total:.2f}s")
    return total, times


def run_optimized(spark):
    """Run optimized pipeline with caching, broadcast joins, and partitioning."""
    print("\n" + "=" * 60)
    print("  ✅  OPTIMIZED PIPELINE")
    print("=" * 60)
    t0 = time.time()

    orders_pruned = spark.read.parquet(PARQUET_ORDERS).select(
        "order_id","customer_id","product_id","order_date",
        "year","month","category","quantity","unit_price","total_amount","status")
    products_pruned = (spark.read.parquet(PARQUET_PRODUCTS)
        .select("product_id","brand","cost_price","is_active")
        .filter(F.col("is_active") == True))
    customers_pruned = spark.read.parquet(PARQUET_CUSTOMERS).select(
        "customer_id","customer_tier","is_premium")

    print("\n[SILVER] Caching silver layer ...")
    silver_df = (orders_pruned
        .filter((F.col("status") == "completed") & (F.col("total_amount") > 0))
        .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .repartition(8, "category"))
    silver_df.persist(StorageLevel.MEMORY_AND_DISK)
    silver_count = silver_df.count()
    print(f"  ✅  Silver cached — {silver_count:,} completed orders")
    silver_df.write.mode("ignore").parquet(SILVER_ORDERS)

    print("\n[GOLD] Broadcast joins ...")
    fact_df = (silver_df
        .join(F.broadcast(products_pruned),  on="product_id",  how="left")
        .join(F.broadcast(customers_pruned), on="customer_id", how="left")
        .withColumn("gross_profit",
            F.round((F.col("unit_price") - F.col("cost_price")) * F.col("quantity"), 2)))
    fact_df.persist(StorageLevel.MEMORY_AND_DISK)
    fact_count = fact_df.count()
    print(f"  ✅  Fact table cached — {fact_count:,} enriched orders")

    times = {}

    t = time.time()
    (fact_df.groupBy("category")
        .agg(F.sum("total_amount").alias("total_revenue"),
             F.count("order_id").alias("order_count"),
             F.avg("total_amount").alias("avg_order_value"),
             F.sum("gross_profit").alias("total_gross_profit"))
        .orderBy(F.desc("total_revenue")).show(truncate=False))
    times["a1"] = time.time() - t
    print(f"  ⏱  Action 1 (Revenue by Category) : {times['a1']:.2f}s")

    t = time.time()
    (fact_df.groupBy("month")
        .agg(F.sum("total_amount").alias("monthly_revenue"))
        .orderBy("month").show(truncate=False))
    times["a2"] = time.time() - t
    print(f"  ⏱  Action 2 (Monthly Revenue)      : {times['a2']:.2f}s")

    t = time.time()
    (fact_df.groupBy("customer_id","customer_tier")
        .agg(F.sum("total_amount").alias("total_spend"))
        .orderBy(F.desc("total_spend")).limit(10).show(truncate=False))
    times["a3"] = time.time() - t
    print(f"  ⏱  Action 3 (Top Customers)        : {times['a3']:.2f}s")

    t = time.time()
    spark.read.parquet(PARQUET_ORDERS).groupBy("status").count().show()
    times["a4"] = time.time() - t
    print(f"  ⏱  Action 4 (Count by Status)      : {times['a4']:.2f}s")

    print("\nWriting partitioned Gold layer ...")
    (fact_df.coalesce(4).write.mode("ignore")
        .partitionBy("month").parquet(GOLD_FACT))
    print(f"  ✅  Gold written: {GOLD_FACT}")

    silver_df.unpersist()
    fact_df.unpersist()

    total = time.time() - t0
    print(f"\n  ✅  OPTIMIZED TOTAL : {total:.2f}s")
    return total, times


def run_demos(spark):
    """Run isolated demonstrations of each optimization technique."""
    print("\n" + "=" * 60)
    print("  🎓  INDIVIDUAL TECHNIQUE DEMONSTRATIONS")
    print("=" * 60)

    print("\n📌 DEMO A: repartition() vs coalesce()")
    df = spark.range(100_000)
    print(f"  Start             : {df.rdd.getNumPartitions()} partitions")
    r = df.repartition(16)
    print(f"  repartition(16)   : {r.rdd.getNumPartitions()} partitions (full shuffle)")
    c = r.coalesce(4)
    print(f"  coalesce(4)       : {c.rdd.getNumPartitions()} partitions (no shuffle)")

    print("\n📌 DEMO B: cache() warm vs cold")
    df2 = spark.read.parquet(PARQUET_ORDERS).limit(200_000)
    df2.cache()
    t = time.time(); df2.count(); cold = time.time() - t
    t = time.time(); df2.count(); warm = time.time() - t
    print(f"  Cold : {cold:.3f}s  |  Warm : {warm:.3f}s  |  Speedup: {cold/max(warm,0.001):.1f}x")
    df2.unpersist()

    print("\n📌 DEMO C: StorageLevel options")
    for name, what, use_case in [
        ("MEMORY_ONLY",    "RAM only",           "Small DFs"),
        ("MEMORY_AND_DISK","RAM + spill to disk","Medium DFs (default)"),
        ("MEMORY_ONLY_SER","RAM serialized",     "Memory-tight"),
        ("DISK_ONLY",      "Disk only",          "Large rarely-reused"),
    ]:
        print(f"  {name:<20} {what:<22} {use_case}")

    print("\n📌 DEMO D: Broadcast vs Sort-Merge Join")
    lg = spark.read.parquet(PARQUET_ORDERS)
    sm = spark.read.parquet(PARQUET_PRODUCTS)
    t = time.time(); lg.join(sm, on="product_id").count(); t1 = time.time() - t
    t = time.time(); lg.join(F.broadcast(sm), on="product_id").count(); t2 = time.time() - t
    print(f"  Sort-Merge : {t1:.2f}s   Broadcast : {t2:.2f}s   Improvement: {(t1-t2)/t1*100:.0f}%")

    print("\n📌 DEMO E: Partition Pruning")
    t = time.time(); fc = spark.read.parquet(GOLD_FACT).count(); tf = time.time() - t
    t = time.time(); jc = spark.read.parquet(GOLD_FACT).filter(F.col("month")==1).count(); tp = time.time() - t
    print(f"  All months : {tf:.2f}s ({fc:,} rows)")
    print(f"  Month=1    : {tp:.2f}s ({jc:,} rows) — 11 dirs skipped!")


def print_report(bt, ot, bm, om):
    """Print the final performance comparison table."""
    print("\n")
    print("╔" + "═" * 65 + "╗")
    print("║       PERFORMANCE COMPARISON — BEFORE vs AFTER                 ║")
    print("╠" + "═" * 65 + "╣")
    print(f"║  {'Metric':<34} {'Baseline':>10}  {'Optimized':>10} ║")
    print("╠" + "═" * 65 + "╣")
    for label, b, o in [
        ("Action 1 — Revenue by Category", bm["a1"], om["a1"]),
        ("Action 2 — Monthly Revenue",     bm["a2"], om["a2"]),
        ("Action 3 — Top Customers",       bm["a3"], om["a3"]),
        ("Action 4 — Count by Status",     bm["a4"], om["a4"]),
        ("TOTAL Pipeline Time",            bt,       ot),
    ]:
        print(f"║  {label:<34} {b:>8.2f}s  {o:>8.2f}s  ║")
    print("╠" + "═" * 65 + "╣")
    pct = (bt - ot) / bt * 100
    print(f"║  {'OVERALL SPEEDUP':<34} {'':>10}  {pct:>9.1f}% ║")
    print("╚" + "═" * 65 + "╝")
    print("\n📌 KEY OPTIMIZATIONS:")
    print("  ✅  Parquet + column pruning  → less data read from disk")
    print("  ✅  persist(MEMORY_AND_DISK)  → no recomputation")
    print("  ✅  broadcast() joins         → zero network shuffle")
    print("  ✅  repartition(category)     → aggregation needs no shuffle")
    print("  ✅  partitionBy(month)        → partition pruning on reads")
    print("  ✅  AQE                       → runtime join/partition tuning")


def main():
    print("╔" + "═" * 65 + "╗")
    print("║   SAP DATA ANALYTICS — PYSPARK OPTIMIZATION PROJECT            ║")
    print("║   Techniques: Partitioning · Caching · Broadcast · Parquet     ║")
    print("╚" + "═" * 65 + "╝")

    print("\n🔧 Setting up environment ...")
    clean_output_dirs()

    print("\n🚀 Starting SparkSession ...")
    spark = create_spark()
    print(f"  ✅  Spark {spark.version} ready")

    generate_dataset(spark)
    bt, bm = run_baseline(spark)
    ot, om = run_optimized(spark)
    run_demos(spark)
    print_report(bt, ot, bm, om)

    spark.stop()
    print("\n✅  Project complete!")


if __name__ == "__main__":
    main()