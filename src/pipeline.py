"""Chicago Food Inspections: Spark & Delta Lake Pipeline (4ijn-s7e5)."""

import datetime
import os
import subprocess
import time

import matplotlib.pyplot as plt
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

BASE_DIR = os.path.abspath(os.environ.get("PIPELINE_DIR", "./data"))
RAW_DIR = os.path.join(BASE_DIR, "raw")
PARQUET_DIR = os.path.join(BASE_DIR, "parquet")
DELTA_DIR = os.path.join(BASE_DIR, "delta")
PLOTS_DIR = os.path.abspath(os.environ.get("PLOTS_DIR", "./report/plots"))

CSV_URL = "https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD"
RAW_CSV = os.path.join(RAW_DIR, "food_inspections.csv")


def dir_size_bytes(path: str) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            total += os.path.getsize(os.path.join(root, name))
    return total


def bench_query(fn, repeats: int = 3):
    fn()  # warmup
    times = []
    res = None
    for _ in range(repeats):
        t0 = time.perf_counter()
        res = fn()
        times.append(time.perf_counter() - t0)
    return sum(times) / len(times), min(times), max(times), res


def build_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("ChicagoFoodInspectionsLakehouse")
        .master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def download_dataset() -> int:
    for d in (RAW_DIR, PARQUET_DIR, DELTA_DIR, PLOTS_DIR):
        os.makedirs(d, exist_ok=True)
    if not os.path.exists(RAW_CSV):
        ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        print(f"Downloading dataset at: {ts}")
        subprocess.run(["curl", "-L", "--fail", "--retry", "3", "-o", RAW_CSV, CSV_URL], check=True)
    size_bytes = os.path.getsize(RAW_CSV)
    print(f"Downloaded CSV size: {size_bytes / (1024**2):.2f} MB ({size_bytes:,} bytes)")
    return size_bytes


def main():
    csv_size_bytes = download_dataset()
    spark = build_spark()
    print("Spark version:", spark.version)
    print("Default parallelism:", spark.sparkContext.defaultParallelism)

    # 1. Explicit schema CSV load
    raw_schema = StructType([
        StructField("Inspection ID", IntegerType(), True),
        StructField("DBA Name", StringType(), True),
        StructField("AKA Name", StringType(), True),
        StructField("License #", StringType(), True),
        StructField("Facility Type", StringType(), True),
        StructField("Risk", StringType(), True),
        StructField("Address", StringType(), True),
        StructField("City", StringType(), True),
        StructField("State", StringType(), True),
        StructField("Zip", StringType(), True),
        StructField("Inspection Date", StringType(), True),
        StructField("Inspection Type", StringType(), True),
        StructField("Results", StringType(), True),
        StructField("Violations", StringType(), True),
        StructField("Latitude", DoubleType(), True),
        StructField("Longitude", DoubleType(), True),
        StructField("Location", StringType(), True),
    ])

    df_csv = (
        spark.read.option("header", "true")
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .schema(raw_schema)
        .csv(RAW_CSV)
    )

    rename_map = {
        "Inspection ID": "inspection_id",
        "DBA Name": "dba_name",
        "AKA Name": "aka_name",
        "License #": "license_number",
        "Facility Type": "facility_type",
        "Risk": "risk",
        "Address": "address",
        "City": "city",
        "State": "state",
        "Zip": "zip",
        "Inspection Date": "inspection_date_str",
        "Inspection Type": "inspection_type",
        "Results": "results",
        "Violations": "violations",
        "Latitude": "latitude",
        "Longitude": "longitude",
        "Location": "location",
    }
    for old_name, new_name in rename_map.items():
        df_csv = df_csv.withColumnRenamed(old_name, new_name)

    df_csv = (
        df_csv.withColumn("inspection_date", F.to_date(F.col("inspection_date_str"), "MM/dd/yyyy"))
        .withColumn("inspection_year", F.year("inspection_date"))
    )
    df_csv.printSchema()
    print(f"Total raw rows: {df_csv.count():,}")

    # 2. CSV -> Partitioned Parquet & compression comparison
    compression_results = []
    pq_paths = {}
    for codec in ["snappy", "gzip", "zstd"]:
        out_path = os.path.join(PARQUET_DIR, f"inspections_{codec}")
        pq_paths[codec] = out_path
        t0 = time.perf_counter()
        df_csv.write.mode("overwrite").option("compression", codec).partitionBy("inspection_year").parquet(out_path)
        write_sec = time.perf_counter() - t0
        size_mb = dir_size_bytes(out_path) / (1024**2)
        compression_results.append({
            "format": f"parquet ({codec})",
            "size_mb": round(size_mb, 2),
            "ratio_vs_csv": round((csv_size_bytes / (1024**2)) / size_mb, 2),
            "write_sec": round(write_sec, 3),
        })

    print("=== STORAGE & COMPRESSION COMPARISON ===")
    for r in compression_results:
        print(r)

    df_csv.createOrReplaceTempView("csv_inspections")
    for codec, path in pq_paths.items():
        spark.read.parquet(path).createOrReplaceTempView(f"pq_{codec}_inspections")

    queries = {
        "Q1_outcomes_by_year": """
            SELECT inspection_year, results, COUNT(*) AS cnt
            FROM {tbl} WHERE inspection_year IS NOT NULL
            GROUP BY inspection_year, results ORDER BY inspection_year, cnt DESC
        """,
        "Q2_fail_rate_by_risk": """
            SELECT risk, COUNT(*) AS total,
                   SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) AS fails,
                   ROUND(100.0 * SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END) / COUNT(*), 2) AS fail_pct
            FROM {tbl} WHERE risk IS NOT NULL
            GROUP BY risk ORDER BY fail_pct DESC
        """,
        "Q3_single_year_top_facilities": """
            SELECT facility_type, COUNT(*) AS cnt
            FROM {tbl} WHERE inspection_year = 2024 AND results = 'Fail'
            GROUP BY facility_type ORDER BY cnt DESC LIMIT 10
        """,
    }

    for qname, tmpl in queries.items():
        for label, tbl in [
            ("CSV", "csv_inspections"),
            ("Parquet-Snappy", "pq_snappy_inspections"),
            ("Parquet-Gzip", "pq_gzip_inspections"),
            ("Parquet-Zstd", "pq_zstd_inspections"),
        ]:
            avg_t, min_t, max_t, _ = bench_query(lambda: spark.sql(tmpl.format(tbl=tbl)).collect())
            print(f"{qname:30s} | {label:15s} | avg={avg_t:.4f}s (min={min_t:.4f}s, max={max_t:.4f}s)")

    spark.sql(queries["Q3_single_year_top_facilities"].format(tbl="csv_inspections")).explain("formatted")
    spark.sql(queries["Q3_single_year_top_facilities"].format(tbl="pq_snappy_inspections")).explain("formatted")

    # 3. Medallion Lakehouse (Bronze -> Silver -> Quarantine -> Gold)
    bronze_path = os.path.join(DELTA_DIR, "bronze_inspections")
    silver_path = os.path.join(DELTA_DIR, "silver_inspections")
    quarantine_path = os.path.join(DELTA_DIR, "quarantine_inspections")
    gold_kpi_path = os.path.join(DELTA_DIR, "gold_yearly_kpis")
    gold_viol_path = os.path.join(DELTA_DIR, "gold_violations")

    spark.read.parquet(pq_paths["snappy"]).withColumn("ingested_at", F.current_timestamp()).write.format("delta").mode("overwrite").save(bronze_path)
    df_bronze = spark.read.format("delta").load(bronze_path)

    df_checked = (
        df_bronze.withColumn("dba_name_clean", F.upper(F.trim(F.col("dba_name"))))
        .withColumn("facility_type_clean", F.initcap(F.trim(F.col("facility_type"))))
        .withColumn("city_clean", F.upper(F.trim(F.col("city"))))
        .withColumn("state_clean", F.upper(F.trim(F.col("state"))))
        .withColumn("results_clean", F.trim(F.col("results")))
        .withColumn("risk_clean", F.trim(F.col("risk")))
        .withColumn("license_num_int", F.expr("try_cast(license_number as bigint)"))
        .withColumn("dq_missing_id", F.col("inspection_id").isNull())
        .withColumn("dq_missing_date", F.col("inspection_date").isNull())
        .withColumn("dq_missing_name", F.col("dba_name_clean").isNull() | (F.col("dba_name_clean") == ""))
        .withColumn(
            "dq_bad_coords",
            (F.col("latitude").isNotNull() & ((F.col("latitude") < 41.0) | (F.col("latitude") > 42.5)))
            | (F.col("longitude").isNotNull() & ((F.col("longitude") < -88.5) | (F.col("longitude") > -87.0))),
        )
        .withColumn("dq_invalid_result", F.col("results_clean").isNull() | (F.col("results_clean") == ""))
        .withColumn(
            "is_valid",
            ~(
                F.col("dq_missing_id")
                | F.col("dq_missing_date")
                | F.col("dq_missing_name")
                | F.col("dq_bad_coords")
                | F.col("dq_invalid_result")
            ),
        )
    )

    df_checked.filter(~F.col("is_valid")).write.format("delta").mode("overwrite").save(quarantine_path)

    df_silver = (
        df_checked.filter(F.col("is_valid"))
        .dropDuplicates(["inspection_id"])
        .withColumn("facility_type", F.coalesce(F.col("facility_type_clean"), F.lit("Unknown")))
        .withColumn("risk", F.coalesce(F.col("risk_clean"), F.lit("Unknown")))
        .withColumn("city", F.coalesce(F.col("city_clean"), F.lit("CHICAGO")))
        .withColumn("state", F.coalesce(F.col("state_clean"), F.lit("IL")))
        .withColumn("zip", F.coalesce(F.trim(F.col("zip")), F.lit("Unknown")))
        .withColumn("dba_name", F.col("dba_name_clean"))
        .withColumn("results", F.col("results_clean"))
        .withColumn("is_fail", (F.col("results") == "Fail").cast("int"))
        .withColumn("is_pass", (F.col("results") == "Pass").cast("int"))
        .withColumn("is_pass_cond", (F.col("results") == "Pass w/ Conditions").cast("int"))
        .withColumn(
            "violation_list",
            F.when(F.col("violations").isNotNull(), F.split(F.col("violations"), r"\s*\|\s*")).otherwise(F.array()),
        )
        .withColumn("violation_count", F.size("violation_list"))
        .select(
            "inspection_id", "dba_name", "aka_name", "license_num_int", "facility_type",
            "risk", "address", "city", "state", "zip", "inspection_date", "inspection_year",
            "inspection_type", "results", "is_fail", "is_pass", "is_pass_cond",
            "violations", "violation_count", "latitude", "longitude",
        )
    )
    df_silver.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(silver_path)

    df_s = spark.read.format("delta").load(silver_path)
    df_s.createOrReplaceTempView("silver")

    df_gold_yearly = (
        df_s.groupBy("inspection_year")
        .agg(
            F.count("*").alias("total_inspections"),
            F.sum("is_pass").alias("passes"),
            F.sum("is_fail").alias("fails"),
            F.sum("is_pass_cond").alias("pass_with_conditions"),
            F.round(100.0 * F.sum("is_fail") / F.count("*"), 2).alias("fail_rate_pct"),
            F.round(100.0 * F.sum("is_pass") / F.count("*"), 2).alias("pass_rate_pct"),
            F.round(F.avg("violation_count"), 2).alias("avg_violations"),
            F.countDistinct("dba_name").alias("unique_establishments"),
        )
        .orderBy("inspection_year")
    )
    df_gold_yearly.write.format("delta").mode("overwrite").save(gold_kpi_path)

    df_gold_viol = (
        df_s.filter(F.col("violations").isNotNull())
        .withColumn("raw_v", F.explode(F.split(F.col("violations"), r"\s*\|\s*")))
        .withColumn("violation_code", F.regexp_extract(F.col("raw_v"), r"^(\d+)\.", 1))
        .withColumn("violation_title", F.trim(F.regexp_extract(F.col("raw_v"), r"^\d+\.\s*([^-]+)", 1)))
        .filter(F.col("violation_code") != "")
        .groupBy("violation_code", "violation_title")
        .agg(
            F.count("*").alias("occurrences"),
            F.sum("is_fail").alias("in_failed_inspections"),
            F.round(100.0 * F.sum("is_fail") / F.count("*"), 2).alias("fail_share_pct"),
        )
        .orderBy(F.desc("occurrences"))
    )
    df_gold_viol.write.format("delta").mode("overwrite").save(gold_viol_path)

    # Delta ACID operations demo
    demo_path = os.path.join(DELTA_DIR, "silver_ops_demo")
    df_s.limit(5000).write.format("delta").mode("overwrite").save(demo_path)
    spark.sql("DROP TABLE IF EXISTS silver_ops_demo")
    spark.sql(f"CREATE TABLE silver_ops_demo USING DELTA LOCATION '{demo_path}'")
    spark.sql("ALTER TABLE silver_ops_demo ADD CONSTRAINT valid_violation_count CHECK (violation_count >= 0)")

    try:
        spark.sql("""
            INSERT INTO silver_ops_demo
            SELECT -999, 'BAD BISTRO', NULL, 123, 'Restaurant', 'Risk 1 (High)', '123 MAIN ST',
                   'CHICAGO', 'IL', '60601', DATE'2026-01-01', 2026, 'Canvass', 'Fail',
                   1, 0, 0, 'test', -5, 41.88, -87.63
        """)
    except Exception as e:
        print("Constraint blocked invalid row:", str(e).splitlines()[0][:160])

    df_s.filter(F.col("inspection_id").isNotNull()).limit(2).withColumn(
        "inspection_id", F.col("inspection_id") + 900000000
    ).write.format("delta").mode("append").save(demo_path)

    existing_id = spark.sql("SELECT inspection_id FROM silver_ops_demo LIMIT 1").collect()[0]["inspection_id"]
    df_merge_src = (
        spark.sql(f"SELECT * FROM silver_ops_demo WHERE inspection_id = {existing_id}")
        .withColumn("results", F.lit("Pass"))
        .unionByName(
            spark.sql(f"SELECT * FROM silver_ops_demo WHERE inspection_id = {existing_id}")
            .withColumn("inspection_id", F.lit(999999999))
            .withColumn("dba_name", F.lit("NEW DEMO CAFE"))
        )
    )
    (
        DeltaTable.forPath(spark, demo_path).alias("t")
        .merge(df_merge_src.alias("s"), "t.inspection_id = s.inspection_id")
        .whenMatchedUpdate(set={"results": "s.results"})
        .whenNotMatchedInsertAll()
        .execute()
    )

    spark.sql("SELECT * FROM silver_ops_demo LIMIT 1").withColumn(
        "inspection_id", F.lit(999999998)
    ).withColumn("data_source_tier", F.lit("gold_curated_demo")).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(demo_path)

    spark.sql("DESCRIBE HISTORY silver_ops_demo").select("version", "timestamp", "operation", "operationMetrics").show(15, truncate=False)

    # 4. KPIs, outcomes, violations & plots
    outcomes_risk = spark.sql("""
        SELECT risk, COUNT(*) AS total,
               ROUND(100.0 * SUM(is_pass) / COUNT(*), 2) AS pass_pct,
               ROUND(100.0 * SUM(is_pass_cond) / COUNT(*), 2) AS pass_cond_pct,
               ROUND(100.0 * SUM(is_fail) / COUNT(*), 2) AS fail_pct
        FROM silver WHERE risk IS NOT NULL AND risk != 'Unknown'
        GROUP BY risk ORDER BY fail_pct DESC
    """)
    outcomes_risk.show(truncate=False)

    plt.rcParams.update({"figure.dpi": 150, "font.size": 10})

    pdf_yr = spark.read.format("delta").load(gold_kpi_path).filter(
        (F.col("inspection_year") >= 2010) & (F.col("inspection_year") <= 2026)
    ).toPandas()
    fig, ax = plt.subplots(figsize=(9, 4.5))
    ax.plot(pdf_yr["inspection_year"], pdf_yr["pass_rate_pct"], marker="o", label="Pass %")
    ax.plot(pdf_yr["inspection_year"], pdf_yr["fail_rate_pct"], marker="s", label="Fail %")
    ax.set_title("Chicago Food Inspection Pass vs. Fail Rates by Year")
    ax.set_xlabel("Inspection Year")
    ax.set_ylabel("Percentage (%)")
    ax.grid(alpha=0.3)
    ax.legend()
    plt.tight_layout()
    plt.savefig(os.path.join(PLOTS_DIR, "outcomes_by_year.png"))
    plt.close()

    pdf_risk = outcomes_risk.toPandas()
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.barh(pdf_risk["risk"], pdf_risk["fail_pct"], color="#c0392b")
    ax.set_title("Inspection Fail Rate by Risk Category")
    ax.set_xlabel("Fail Rate (%)")
    ax.invert_yaxis()
    plt.tight_layout()
    plt.savefig(os.path.join(PLOTS_DIR, "fail_rate_by_risk.png"))
    plt.close()

    pdf_viol = spark.read.format("delta").load(gold_viol_path).limit(10).toPandas()
    labels = pdf_viol["violation_code"].astype(str) + ": " + pdf_viol["violation_title"].str.slice(0, 35)
    fig, ax = plt.subplots(figsize=(9, 4.8))
    ax.barh(labels, pdf_viol["occurrences"], color="#2980b9")
    ax.set_title("Top 10 Most Frequent Food Inspection Violations")
    ax.set_xlabel("Occurrences")
    ax.invert_yaxis()
    plt.tight_layout()
    plt.savefig(os.path.join(PLOTS_DIR, "top_violations.png"))
    plt.close()

    labels_sz = ["CSV (raw)"] + [r["format"] for r in compression_results]
    vals_sz = [round(csv_size_bytes / (1024**2), 2)] + [r["size_mb"] for r in compression_results]
    fig, ax = plt.subplots(figsize=(7.5, 4))
    bars = ax.bar(labels_sz, vals_sz, color=["#7f8c8d", "#27ae60", "#2980b9", "#8e44ad"])
    ax.set_title("Storage Size: Raw CSV vs. Partitioned Parquet Codecs")
    ax.set_ylabel("Size (MB)")
    for b in bars:
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + 2, f"{b.get_height():.1f}", ha="center", fontsize=9)
    plt.tight_layout()
    plt.savefig(os.path.join(PLOTS_DIR, "storage_comparison.png"))
    plt.close()

    # 5. Incremental batches & idempotency
    inc_path = os.path.join(DELTA_DIR, "silver_incremental")
    batches = [
        ("Batch 1 (<=2022)", df_s.filter(F.col("inspection_year") <= 2022)),
        ("Batch 2 (2023-2024)", df_s.filter((F.col("inspection_year") >= 2023) & (F.col("inspection_year") <= 2024))),
        ("Batch 3 (>=2025)", df_s.filter(F.col("inspection_year") >= 2025)),
    ]

    def upsert_batch(bdf):
        if not DeltaTable.isDeltaTable(spark, inc_path):
            bdf.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(inc_path)
        else:
            (
                DeltaTable.forPath(spark, inc_path).alias("t")
                .merge(bdf.alias("s"), "t.inspection_id = s.inspection_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

    for label, bdf in batches:
        t0 = time.perf_counter()
        upsert_batch(bdf)
        print(f"{label:20s} | elapsed={time.perf_counter() - t0:.2f}s | rows={spark.read.format('delta').load(inc_path).count():,}")

    upsert_batch(batches[1][1])
    dups = spark.read.format("delta").load(inc_path).groupBy("inspection_id").count().filter(F.col("count") > 1).count()
    print(f"Idempotency rerun duplicate inspection_ids: {dups}")

    # Optimization benchmarks
    unpart_path = os.path.join(PARQUET_DIR, "inspections_unpartitioned")
    df_s.write.mode("overwrite").parquet(unpart_path)
    df_unpart = spark.read.parquet(unpart_path)

    t_unpart, _, _, _ = bench_query(lambda: df_unpart.filter(F.col("inspection_year") == 2024).groupBy("results").count().collect())
    t_part, _, _, _ = bench_query(lambda: df_s.filter(F.col("inspection_year") == 2024).groupBy("results").count().collect())
    print(f"Opt 1 (Partition Pruning) -> unpartitioned={t_unpart:.4f}s | partitioned={t_part:.4f}s")

    spark.catalog.clearCache()
    def q_suite(df_in):
        return (
            df_in.filter(F.col("is_fail") == 1).count(),
            df_in.groupBy("risk").count().collect(),
            df_in.groupBy("facility_type").agg(F.avg("violation_count")).collect(),
        )

    t_nocache, _, _, _ = bench_query(lambda: q_suite(df_s))
    df_cached = df_s.cache()
    df_cached.count()
    t_cache, _, _, _ = bench_query(lambda: q_suite(df_cached))
    df_cached.unpersist()
    print(f"Opt 2 (Caching) -> no_cache={t_nocache:.4f}s | cached={t_cache:.4f}s")

    risk_dim = spark.createDataFrame([
        ("Risk 1 (High)", 1, "Immediate critical hazard potential"),
        ("Risk 2 (Medium)", 2, "Moderate foodborne illness risk"),
        ("Risk 3 (Low)", 3, "Lowest food safety risk"),
        ("All", 0, "Applies to all categories"),
    ], ["risk", "risk_priority", "risk_desc"])

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    j_no_bc = df_s.join(risk_dim, "risk").groupBy("risk_priority").agg(F.sum("is_fail").alias("fails"))
    t_nobc, _, _, _ = bench_query(lambda: j_no_bc.collect())

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)
    j_bc = df_s.join(F.broadcast(risk_dim), "risk").groupBy("risk_priority").agg(F.sum("is_fail").alias("fails"))
    t_bc, _, _, _ = bench_query(lambda: j_bc.collect())
    print(f"Opt 3 (Broadcast Join) -> sort_merge={t_nobc:.4f}s | broadcast={t_bc:.4f}s")

    spark.stop()
    print("Done.")


if __name__ == "__main__":
    main()
