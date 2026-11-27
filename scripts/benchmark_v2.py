import os
import sys
import json
import time
import traceback
import statistics
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    IntegerType,
    DoubleType,
)

# ============
# KONFIGURASI
# ============

INPUT = "/app/data/raw/train.csv"

ICEBERG_TABLE = "lake.banjir.train"
HDFS_CURRENT = "hdfs://namenode:8020/bench/flood/current"
HDFS_CHANGES = "hdfs://namenode:8020/bench/flood/changes"

# Setiap eksekusi mendapatkan file hasil tersendiri.
RESULT_DIR = "/app/results/runs"
RUN_ID = None
RUN_MODE = None
RESULT_FILE = None

EXPECTED_ROWS = 1_117_957

# Jumlah baris untuk setiap skenario perubahan data.
# Bisa dioverride melalui environment variable CHANGE_COUNTS.
DEFAULT_CHANGE_COUNTS = [
    1,
    round(EXPECTED_ROWS * 0.001),  # 0,1%
    round(EXPECTED_ROWS * 0.01),    # 1%
    round(EXPECTED_ROWS * 0.05),    # 5%
    round(EXPECTED_ROWS * 0.10),    # 10%
]

CHANGE_COUNTS = [
    int(value.strip())
    for value in os.getenv(
        "CHANGE_COUNTS",
        ",".join(map(str, DEFAULT_CHANGE_COUNTS)),
    ).split(",")
    if value.strip()
]

UPDATE_VALUE = 0.999999

FEATURES = [
    "MonsoonIntensity",
    "TopographyDrainage",
    "RiverManagement",
    "Deforestation",
    "Urbanization",
    "ClimateChange",
    "DamsQuality",
    "Siltation",
    "AgriculturalPractices",
    "Encroachments",
    "IneffectiveDisasterPreparedness",
    "DrainageSystems",
    "CoastalVulnerability",
    "Landslides",
    "Watersheds",
    "DeterioratingInfrastructure",
    "PopulationScore",
    "WetlandLoss",
    "InadequatePlanning",
    "PoliticalFactors",
]

SCHEMA = StructType(
    [StructField("id", LongType(), False)]
    + [StructField(name, IntegerType(), True) for name in FEATURES]
    + [StructField("FloodProbability", DoubleType(), True)]
)


# ============================================================
# SPARK SESSION
# ============================================================

def create_spark():
    return (
        SparkSession.builder
        .appName("LakehouseBanjirBenchmark")
        .master("local[2]")
        .config("spark.driver.memory", "1800m")
        .config("spark.executor.memory", "1800m")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .config("spark.sql.adaptive.enabled", "false")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions."
            "IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.lake",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config(
            "spark.sql.catalog.lake.warehouse",
            "s3a://lakehouse/warehouse",
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            "http://minio:9000",
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.getenv("MINIO_ROOT_USER", "lakeadmin"),
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.getenv(
                "MINIO_ROOT_PASSWORD",
                "change-this-password",
            ),
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .getOrCreate()
    )


# ============================================================
# UTILITAS HASIL BENCHMARK
# ============================================================

def initialize_run(mode):
    """
    Membuat ID dan file baru untuk setiap eksekusi.

    Contoh:
        results/runs/run_001.jsonl
        results/runs/run_002.jsonl
    """
    global RUN_ID, RUN_MODE, RESULT_FILE

    os.makedirs(RESULT_DIR, exist_ok=True)

    existing_runs = []

    for filename in os.listdir(RESULT_DIR):
        if filename.startswith("run_") and filename.endswith(".jsonl"):
            number = filename[4:-6]

            if number.isdigit():
                existing_runs.append(int(number))

    next_run = max(existing_runs, default=0) + 1

    RUN_ID = f"run_{next_run:03d}"
    RUN_MODE = mode

    RESULT_FILE = os.path.join(
        RESULT_DIR,
        f"{RUN_ID}.jsonl",
    )

    print("=" * 60, flush=True)
    print(f"ID eksekusi : {RUN_ID}", flush=True)
    print(f"Mode        : {RUN_MODE}", flush=True)
    print(f"File hasil  : {RESULT_FILE}", flush=True)
    print("=" * 60, flush=True)


def save_result(record):
    if RESULT_FILE is None or RUN_ID is None:
        raise RuntimeError(
            "Run belum diinisialisasi. "
            "Panggil initialize_run() terlebih dahulu."
        )

    record["run_id"] = RUN_ID
    record["mode"] = RUN_MODE
    record["timestamp_utc"] = datetime.now(
        timezone.utc
    ).isoformat()

    with open(RESULT_FILE, "a", encoding="utf-8") as file:
        file.write(
            json.dumps(
                record,
                ensure_ascii=False,
                default=str,
            ) + "\n"
        )

    print(
        json.dumps(
            record,
            ensure_ascii=False,
            indent=2,
            default=str,
        ),
        flush=True,
    )


def read_source(spark):
    if not os.path.isfile(INPUT):
        raise FileNotFoundError(
            f"Dataset tidak ditemukan: {INPUT}"
        )

    return (
        spark.read
        .option("header", True)
        .option("mode", "FAILFAST")
        .schema(SCHEMA)
        .csv("file://" + INPUT)
    )


def read_iceberg(spark, table=ICEBERG_TABLE):
    return spark.table(table)


def read_parquet(spark, path=HDFS_CURRENT):
    return spark.read.parquet(path)


# ============================================================
# MODE INIT
# ============================================================

def init_data(spark):
    source = read_source(spark)
    rows = source.count()

    if rows != EXPECTED_ROWS:
        raise RuntimeError(
            f"Jumlah baris sumber salah: {rows}; "
            f"ekspektasi {EXPECTED_ROWS}"
        )

    (
        source.writeTo(ICEBERG_TABLE)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .createOrReplace()
    )

    source.write.mode("overwrite").parquet(HDFS_CURRENT)

    iceberg_rows = read_iceberg(spark).count()
    parquet_rows = read_parquet(spark).count()

    if (
        iceberg_rows != EXPECTED_ROWS
        or parquet_rows != EXPECTED_ROWS
    ):
        raise RuntimeError(
            "Validasi init gagal: "
            f"Iceberg={iceberg_rows}, "
            f"Parquet={parquet_rows}"
        )

    save_result({
        "operation": "init",
        "expected_rows": EXPECTED_ROWS,
        "iceberg_rows": iceberg_rows,
        "parquet_rows": parquet_rows,
        "passed": True,
    })

    print(
        f"INIT SELESAI: {rows:,} baris ditulis ke kedua sistem.",
        flush=True,
    )


# ============================================================
# MODE VALIDATE
# ============================================================

def validate_data(spark):
    systems = {}

    for name, df in [
        ("iceberg", read_iceberg(spark)),
        ("parquet", read_parquet(spark)),
    ]:
        stats = df.agg(
            F.count("*").alias("rows"),
            F.countDistinct("id").alias("distinct_ids"),
            F.sum("FloodProbability").alias("probability_sum"),
            F.avg("FloodProbability").alias("probability_avg"),
        ).first().asDict()

        systems[name] = {
            "rows": int(stats["rows"]),
            "distinct_ids": int(stats["distinct_ids"]),
            "probability_sum": float(stats["probability_sum"]),
            "probability_avg": float(stats["probability_avg"]),
        }

    iceberg = systems["iceberg"]
    parquet = systems["parquet"]

    passed = (
        iceberg["rows"] == EXPECTED_ROWS
        and parquet["rows"] == EXPECTED_ROWS
        and iceberg["distinct_ids"] == EXPECTED_ROWS
        and parquet["distinct_ids"] == EXPECTED_ROWS
        and abs(
            iceberg["probability_sum"]
            - parquet["probability_sum"]
        ) < 1e-6
        and abs(
            iceberg["probability_avg"]
            - parquet["probability_avg"]
        ) < 1e-9
    )

    save_result({
        "operation": "validation",
        "systems": systems,
        "passed": passed,
    })

    if not passed:
        raise RuntimeError("Validasi kedua sistem gagal.")

    print("VALIDASI LULUS.", flush=True)


# ============================================================
# MODE BENCHMARK ANALITIK
# ============================================================


def analytics_queries(df):
    # Statistik deskriptif untuk seluruh 20 faktor risiko.
    feature_aggregations = []

    for feature in FEATURES:
        feature_aggregations.extend([
            F.avg(feature).alias(f"{feature}_avg"),
            F.min(feature).alias(f"{feature}_min"),
            F.max(feature).alias(f"{feature}_max"),
            F.stddev(feature).alias(f"{feature}_stddev"),
        ])

    feature_aggregations.extend([
        F.avg("FloodProbability").alias("probability_avg"),
        F.min("FloodProbability").alias("probability_min"),
        F.max("FloodProbability").alias("probability_max"),
        F.stddev("FloodProbability").alias("probability_stddev"),
    ])

    return {
        "count_all": lambda: df.count(),

        "probability_avg": lambda: (
            df.agg(F.avg("FloodProbability")).first()[0]
        ),

        "monsoon_group": lambda: (
            df.groupBy("MonsoonIntensity")
            .agg(
                F.count("*").alias("n"),
                F.avg("FloodProbability").alias(
                    "avg_probability"
                ),
            )
            .orderBy("MonsoonIntensity")
            .collect()
        ),

        "feature_summary": lambda: (
            df.agg(*feature_aggregations).first()
        ),

        "correlation": lambda: [
            (
                feature,
                df.stat.corr(feature, "FloodProbability")
            )
            for feature in FEATURES
        ],
    }


def benchmark_analytics(spark):
    for system in ("iceberg", "parquet"):
        df = (
            read_iceberg(spark)
            if system == "iceberg"
            else read_parquet(spark)
        )

        queries = analytics_queries(df)

        for query_name, query_fn in queries.items():
            print(
                f"Benchmark {system}/{query_name}",
                flush=True,
            )

            # Warm-up tidak masuk hasil pengukuran.
            query_fn()

            samples = []

            for repeat in range(1, 6):
                start = time.perf_counter()
                query_fn()
                elapsed = time.perf_counter() - start

                samples.append(elapsed)

                save_result({
                    "operation": "analytics",
                    "system": system,
                    "query": query_name,
                    "repeat": repeat,
                    "seconds": elapsed,
                    "passed": True,
                })

            ordered = sorted(samples)
            median = ordered[len(ordered) // 2]

            save_result({
                "operation": "analytics_summary",
                "system": system,
                "query": query_name,
                "samples_seconds": samples,
                "median_seconds": median,
                "passed": True,
            })


# ============================================================
# MODE PERUBAHAN DATA
# ============================================================


# ============================================================
# MODE PERUBAHAN DATA BERTINGKAT
# ============================================================

def target_predicate(min_id, change_rows):
    """
    Target deterministik berdasarkan rentang ID.
    """
    return (
        (F.col("id") >= min_id)
        & (F.col("id") < min_id + change_rows)
    )


def cleanup_change_test(spark, system, table, path, temp_path):
    """
    Membersihkan tabel atau direktori pengujian.
    Dipanggil juga ketika pengujian mengalami error.
    """
    if system == "iceberg":
        spark.sql(f"DROP TABLE IF EXISTS {table}")

    else:
        jvm = spark._jvm
        conf = spark._jsc.hadoopConfiguration()

        original = jvm.org.apache.hadoop.fs.Path(path)
        temp = jvm.org.apache.hadoop.fs.Path(temp_path)
        fs = original.getFileSystem(conf)

        if fs.exists(original):
            fs.delete(original, True)

        if fs.exists(temp):
            fs.delete(temp, True)


def change_test(
    spark,
    system,
    operation,
    change_rows,
    min_id,
    max_id,
    sample_type,
    repeat,
):
    """
    Satu percobaan benchmark perubahan data.

    sample_type:
        warmup      = pengujian pemanasan, tidak masuk median
        measurement = pengujian utama

    Setiap percobaan menggunakan dataset awal yang baru.
    """

    if operation not in ("insert", "update", "delete"):
        raise ValueError(f"Operasi tidak dikenal: {operation}")

    if system not in ("iceberg", "parquet"):
        raise ValueError(f"Sistem tidak dikenal: {system}")

    if sample_type not in ("warmup", "measurement"):
        raise ValueError(
            f"Jenis sampel tidak dikenal: {sample_type}"
        )

    # Identitas unik untuk setiap percobaan.
    suffix = (
        f"{RUN_ID}_{system}_{operation}_"
        f"{change_rows}_{sample_type}_{repeat}"
    )

    table = f"lake.banjir.change_{suffix}"

    path = (
        f"{HDFS_CHANGES}/{RUN_ID}/"
        f"{system}_{operation}_{change_rows}_"
        f"{sample_type}_{repeat}"
    )

    temp_path = f"{path}_tmp"

    insert_df = None

    try:
        source = read_source(spark)

        # ----------------------------------------------------
        # 1. Persiapan dataset awal di luar timer
        # ----------------------------------------------------

        if system == "iceberg":
            (
                source.writeTo(table)
                .using("iceberg")
                .tableProperty("format-version", "2")
                .createOrReplace()
            )

            df = spark.table(table)

        else:
            source.write.mode("overwrite").parquet(path)
            df = spark.read.parquet(path)

        before = df.count()

        if before != EXPECTED_ROWS:
            raise RuntimeError(
                f"Dataset awal {system} tidak sesuai: "
                f"{before} baris."
            )

        predicate = target_predicate(min_id, change_rows)

        target_count = df.where(predicate).count()

        if target_count != change_rows:
            raise RuntimeError(
                f"Target {system}/{operation} tidak sesuai: "
                f"diminta={change_rows}, "
                f"ditemukan={target_count}"
            )

        # Persiapan data INSERT dilakukan sebelum timer.
        if operation == "insert":
            insert_df = (
                source.where(predicate)
                .withColumn(
                    "id",
                    (
                        F.col("id")
                        - F.lit(min_id)
                        + F.lit(max_id + 1)
                    ).cast("long"),
                )
                .cache()
            )

            prepared_insert_rows = insert_df.count()

            if prepared_insert_rows != change_rows:
                raise RuntimeError(
                    "Jumlah data INSERT yang disiapkan tidak sesuai."
                )

        # Pastikan nilai UPDATE belum digunakan oleh target.
        if operation == "update":
            collision_count = (
                df.where(
                    predicate
                    & (
                        F.col("FloodProbability")
                        == UPDATE_VALUE
                    )
                )
                .count()
            )

            if collision_count != 0:
                raise RuntimeError(
                    "UPDATE_VALUE sudah digunakan oleh "
                    "sebagian data target."
                )

        # ----------------------------------------------------
        # 2. Eksekusi operasi, mulai timer
        # ----------------------------------------------------

        start = time.perf_counter()

        if system == "iceberg":

            if operation == "insert":
                insert_df.writeTo(table).append()

            elif operation == "update":
                spark.sql(
                    f"""
                    UPDATE {table}
                    SET FloodProbability = {UPDATE_VALUE}
                    WHERE id >= {min_id}
                      AND id < {min_id + change_rows}
                    """
                )

            elif operation == "delete":
                spark.sql(
                    f"""
                    DELETE FROM {table}
                    WHERE id >= {min_id}
                      AND id < {min_id + change_rows}
                    """
                )

        else:
            jvm = spark._jvm
            conf = spark._jsc.hadoopConfiguration()

            original = jvm.org.apache.hadoop.fs.Path(path)
            temp = jvm.org.apache.hadoop.fs.Path(temp_path)
            fs = original.getFileSystem(conf)

            if fs.exists(temp):
                if not fs.delete(temp, True):
                    raise RuntimeError(
                        f"Gagal membersihkan staging: {temp_path}"
                    )

            if operation == "insert":

                insert_df.write.mode("append").parquet(path)

            else:

                if operation == "update":
                    changed_df = df.withColumn(
                        "FloodProbability",
                        F.when(
                            predicate,
                            F.lit(UPDATE_VALUE),
                        ).otherwise(
                            F.col("FloodProbability")
                        ),
                    )

                else:
                    changed_df = df.where(~predicate)

                # Tulis hasil perubahan ke staging.
                changed_df.write.mode("overwrite").parquet(
                    temp_path
                )

                if not fs.exists(temp):
                    raise RuntimeError(
                        f"Staging tidak ditemukan: {temp_path}"
                    )

                # Ganti direktori setelah penulisan staging selesai.
                if fs.exists(original):
                    if not fs.delete(original, True):
                        raise RuntimeError(
                            f"Gagal menghapus direktori lama: {path}"
                        )

                if not fs.rename(temp, original):
                    raise RuntimeError(
                        f"Gagal mengganti direktori: {path}"
                    )

        elapsed = time.perf_counter() - start

        # ----------------------------------------------------
        # 3. Validasi hasil di luar timer
        # ----------------------------------------------------

        if system == "iceberg":
            result_df = spark.table(table)
        else:
            result_df = spark.read.parquet(path)

        after = result_df.count()

        if operation == "insert":
            expected_rows = before + change_rows

        elif operation == "delete":
            expected_rows = before - change_rows

        else:
            expected_rows = before

        if after != expected_rows:
            raise RuntimeError(
                f"{system}/{operation}: jumlah baris tidak sesuai. "
                f"Sebelum={before}, sesudah={after}, "
                f"seharusnya={expected_rows}"
            )

        if operation == "insert":

            validated_rows = (
                result_df.where(
                    (F.col("id") > max_id)
                    & (F.col("id") <= max_id + change_rows)
                )
                .count()
            )

            if validated_rows != change_rows:
                raise RuntimeError(
                    f"Validasi INSERT gagal: "
                    f"{validated_rows}/{change_rows} baris."
                )

        elif operation == "update":

            validated_rows = (
                result_df.where(
                    predicate
                    & (
                        F.col("FloodProbability")
                        == UPDATE_VALUE
                    )
                )
                .count()
            )

            if validated_rows != change_rows:
                raise RuntimeError(
                    f"Validasi UPDATE gagal: "
                    f"{validated_rows}/{change_rows} baris."
                )

        else:

            remaining_rows = (
                result_df.where(predicate).count()
            )

            validated_rows = change_rows - remaining_rows

            if remaining_rows != 0:
                raise RuntimeError(
                    f"Validasi DELETE gagal: "
                    f"{remaining_rows} baris target "
                    "masih ditemukan."
                )

        change_percent = (
            change_rows / EXPECTED_ROWS
        ) * 100

        record = {
            "operation": operation,
            "system": system,
            "sample_type": sample_type,
            "repeat": repeat,
            "scenario_rows": change_rows,
            "change_percent": round(change_percent, 6),
            "seconds": elapsed,
            "rows_before": before,
            "rows_after": after,
            "expected_rows_after": expected_rows,
            "validated_changed_rows": validated_rows,
            "passed": True,
            "note": (
                "Dataset awal disiapkan sebelum timer. "
                "Validasi dilakukan setelah timer. "
                "Parquet UPDATE/DELETE menggunakan staging "
                "dan penggantian direktori."
            ),
        }

        save_result(record)

        return elapsed

    finally:
        # Cache data INSERT harus dilepas.
        if insert_df is not None:
            insert_df.unpersist()

        # Bersihkan tabel/direktori meskipun terjadi error.
        cleanup_change_test(
            spark,
            system,
            table,
            path,
            temp_path,
        )


def run_changes(spark):

    # Jumlah pengulangan dan warm-up bisa diatur melalui
    # environment variable.
    warmup_count = int(os.getenv("CHANGE_WARMUPS", "1"))
    repeat_count = int(os.getenv("CHANGE_REPEATS", "5"))

    if warmup_count < 0:
        raise ValueError("CHANGE_WARMUPS tidak boleh negatif.")

    if repeat_count < 1:
        raise ValueError("CHANGE_REPEATS minimal 1.")

    print("=" * 65, flush=True)
    print("BENCHMARK INSERT / UPDATE / DELETE", flush=True)
    print(f"Skala pengujian : {CHANGE_COUNTS}", flush=True)
    print(f"Warm-up         : {warmup_count}", flush=True)
    print(f"Pengulangan     : {repeat_count}", flush=True)
    print("=" * 65, flush=True)

    # Pastikan penyimpanan utama masih konsisten.
    validate_data(spark)

    # Periksa ID dataset.
    source = read_source(spark)

    stats = source.agg(
        F.count("*").alias("rows"),
        F.countDistinct("id").alias("distinct_ids"),
        F.min("id").alias("min_id"),
        F.max("id").alias("max_id"),
    ).first()

    total_rows = int(stats["rows"])
    distinct_ids = int(stats["distinct_ids"])
    min_id = int(stats["min_id"])
    max_id = int(stats["max_id"])

    if total_rows != EXPECTED_ROWS:
        raise RuntimeError(
            f"Jumlah data sumber salah: {total_rows}"
        )

    if distinct_ids != total_rows:
        raise RuntimeError("ID dataset tidak unik.")

    if max_id - min_id + 1 != total_rows:
        raise RuntimeError(
            "ID dataset tidak berurutan tanpa celah. "
            "Benchmark dibatalkan."
        )

    for change_rows in CHANGE_COUNTS:
        if change_rows <= 0 or change_rows > EXPECTED_ROWS:
            raise ValueError(
                f"Skala perubahan tidak valid: {change_rows}"
            )

    operations = ("insert", "update", "delete")
    systems = ("iceberg", "parquet")

    # --------------------------------------------------------
    # Jalankan setiap kombinasi skenario
    # --------------------------------------------------------

    for scale_index, change_rows in enumerate(CHANGE_COUNTS):

        for operation_index, operation in enumerate(operations):

            print("\n" + "=" * 65, flush=True)
            print(
                f"SKENARIO: {operation.upper()} "
                f"{change_rows:,} BARIS",
                flush=True,
            )
            print("=" * 65, flush=True)

            # Bergantian agar satu sistem tidak selalu
            # mendapat urutan pengujian pertama.
            base_order = (
                ("iceberg", "parquet")
                if (scale_index + operation_index) % 2 == 0
                else ("parquet", "iceberg")
            )

            # ------------------------------------------------
            # 1. Warm-up
            # ------------------------------------------------

            for warmup_index in range(1, warmup_count + 1):

                warmup_order = (
                    base_order
                    if warmup_index % 2 == 1
                    else tuple(reversed(base_order))
                )

                for system in warmup_order:

                    print(
                        f"WARM-UP {system}/{operation}: "
                        f"{change_rows:,} baris",
                        flush=True,
                    )

                    change_test(
                        spark=spark,
                        system=system,
                        operation=operation,
                        change_rows=change_rows,
                        min_id=min_id,
                        max_id=max_id,
                        sample_type="warmup",
                        repeat=warmup_index,
                    )

            # ------------------------------------------------
            # 2. Pengukuran utama
            # ------------------------------------------------

            samples = {
                "iceberg": [],
                "parquet": [],
            }

            for repeat in range(1, repeat_count + 1):

                # Urutan sistem dibalik setiap pengulangan.
                measurement_order = (
                    base_order
                    if repeat % 2 == 1
                    else tuple(reversed(base_order))
                )

                for system in measurement_order:

                    print(
                        f"MEASUREMENT {repeat}/{repeat_count} "
                        f"{system}/{operation}: "
                        f"{change_rows:,} baris",
                        flush=True,
                    )

                    elapsed = change_test(
                        spark=spark,
                        system=system,
                        operation=operation,
                        change_rows=change_rows,
                        min_id=min_id,
                        max_id=max_id,
                        sample_type="measurement",
                        repeat=repeat,
                    )

                    samples[system].append(elapsed)

            # ------------------------------------------------
            # 3. Hitung median dan simpan ringkasan
            # ------------------------------------------------

            for system in systems:

                system_samples = samples[system]

                median_seconds = statistics.median(
                    system_samples
                )

                save_result({
                    "operation": f"{operation}_summary",
                    "system": system,
                    "scenario_rows": change_rows,
                    "change_percent": round(
                        (change_rows / EXPECTED_ROWS) * 100,
                        6,
                    ),
                    "repeat_count": repeat_count,
                    "samples_seconds": system_samples,
                    "median_seconds": median_seconds,
                    "passed": True,
                    "note": (
                        "Median dihitung dari pengukuran utama. "
                        "Warm-up tidak dimasukkan."
                    ),
                })

    print("\n" + "=" * 65, flush=True)
    print("BENCHMARK PERUBAHAN DATA SELESAI.", flush=True)
    print("=" * 65, flush=True)



# ============================================================
# MAIN
# ============================================================

def main():
    valid_modes = (
        "init",
        "validate",
        "benchmark",
        "changes",
    )

    if len(sys.argv) != 2 or sys.argv[1] not in valid_modes:
        print(
            "Penggunaan: benchmark_v2.py "
            "{init|validate|benchmark|changes}",
            file=sys.stderr,
        )
        sys.exit(2)

    mode = sys.argv[1]

    initialize_run(mode)

    spark = create_spark()

    try:
        if mode == "init":
            init_data(spark)
        elif mode == "validate":
            validate_data(spark)
        elif mode == "benchmark":
            benchmark_analytics(spark)
        elif mode == "changes":
            run_changes(spark)

    except Exception:
        traceback.print_exc()
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
