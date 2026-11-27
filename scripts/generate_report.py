
import csv
import json
import statistics
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


# ============================================================
# KONFIGURASI
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent
INPUT_DIR = BASE_DIR / "results" / "runs"
REPORT_DIR = BASE_DIR / "results" / "report"
CSV_DIR = REPORT_DIR / "csv"
CHART_DIR = REPORT_DIR / "charts"

SYSTEMS = ["iceberg", "parquet"]

SYSTEM_LABELS = {
    "iceberg": "MinIO + Iceberg",
    "parquet": "HDFS + Parquet",
}

QUERY_LABELS = {
    "count_all": "Count All",
    "probability_avg": "Probability Average",
    "monsoon_group": "Monsoon Group",
    "feature_summary": "Feature Summary",
    "correlation": "Correlation",
}


# ============================================================
# UTILITAS
# ============================================================

def read_all_records():
    records = []

    for file_path in sorted(INPUT_DIR.glob("*.jsonl")):
        print(f"Membaca {file_path.name}")

        with file_path.open(encoding="utf-8") as file:
            for line_number, line in enumerate(file, start=1):
                if not line.strip():
                    continue

                try:
                    record = json.loads(line)
                    record["_source_file"] = file_path.name
                    record["_source_line"] = line_number
                    records.append(record)

                except json.JSONDecodeError as error:
                    print(
                        f"JSON error {file_path.name}:"
                        f"{line_number}: {error}"
                    )

    return records


def write_csv(filename, rows, columns):
    output = CSV_DIR / filename

    with output.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=columns,
            extrasaction="ignore"
        )
        writer.writeheader()
        writer.writerows(rows)

    print(f"CSV dibuat: {output}")


def sample_statistics(samples):
    values = [float(x) for x in samples]

    return {
        "sample_count": len(values),
        "minimum_seconds": min(values),
        "maximum_seconds": max(values),
        "mean_seconds": statistics.mean(values),
        "median_seconds": statistics.median(values),
        "stddev_seconds": (
            statistics.stdev(values)
            if len(values) > 1 else 0.0
        ),
    }


def speed_difference(iceberg, parquet):
    if parquet == 0:
        return None

    return ((parquet - iceberg) / parquet) * 100


def save_chart(filename):
    plt.tight_layout()
    plt.savefig(
        CHART_DIR / filename,
        dpi=300,
        bbox_inches="tight"
    )
    plt.close()
    print(f"Grafik dibuat: {CHART_DIR / filename}")


# ============================================================
# 1. BENCHMARK ANALITIK
# ============================================================

def process_analytics(records):
    summaries = [
        r for r in records
        if r.get("operation") == "analytics_summary"
    ]

    rows = []

    for record in summaries:
        samples = record.get("samples_seconds", [])

        if not samples or not record.get("passed", False):
            continue

        stats = sample_statistics(samples)

        rows.append({
            "run_id": record.get("run_id"),
            "query": record.get("query"),
            "query_label": QUERY_LABELS.get(
                record.get("query"),
                record.get("query")
            ),
            "system": record.get("system"),
            "system_label": SYSTEM_LABELS.get(
                record.get("system")
            ),
            **stats,
            "passed": record.get("passed"),
        })

    rows.sort(key=lambda r: (
        r["query"] or "",
        r["system"] or ""
    ))

    write_csv(
        "analytics_summary.csv",
        rows,
        [
            "run_id",
            "query",
            "query_label",
            "system",
            "system_label",
            "sample_count",
            "minimum_seconds",
            "maximum_seconds",
            "mean_seconds",
            "median_seconds",
            "stddev_seconds",
            "passed",
        ]
    )

    # Tabel perbandingan kedua sistem
    comparisons = []

    queries = sorted(set(r["query"] for r in rows))

    for query in queries:
        iceberg = next(
            (
                r["median_seconds"] for r in rows
                if r["query"] == query
                and r["system"] == "iceberg"
            ),
            None
        )

        parquet = next(
            (
                r["median_seconds"] for r in rows
                if r["query"] == query
                and r["system"] == "parquet"
            ),
            None
        )

        if iceberg is None or parquet is None:
            continue

        comparisons.append({
            "query": query,
            "query_label": QUERY_LABELS.get(query, query),
            "iceberg_median_seconds": iceberg,
            "parquet_median_seconds": parquet,
            "iceberg_faster_percent": speed_difference(
                iceberg, parquet
            ),
            "faster_system": (
                "iceberg" if iceberg < parquet
                else "parquet" if parquet < iceberg
                else "equal"
            ),
        })

    write_csv(
        "analytics_comparison.csv",
        comparisons,
        [
            "query",
            "query_label",
            "iceberg_median_seconds",
            "parquet_median_seconds",
            "iceberg_faster_percent",
            "faster_system",
        ]
    )

    # Grafik analitik
    if comparisons:
        labels = [r["query_label"] for r in comparisons]
        iceberg_values = [
            r["iceberg_median_seconds"] for r in comparisons
        ]
        parquet_values = [
            r["parquet_median_seconds"] for r in comparisons
        ]

        x = list(range(len(labels)))
        width = 0.36

        plt.figure(figsize=(11, 6))
        plt.bar(
            [i - width / 2 for i in x],
            iceberg_values,
            width,
            label="MinIO + Iceberg"
        )
        plt.bar(
            [i + width / 2 for i in x],
            parquet_values,
            width,
            label="HDFS + Parquet"
        )

        plt.xticks(x, labels, rotation=15)
        plt.ylabel("Median execution time (seconds)")
        plt.xlabel("Analytical query")
        plt.title("Analytical Query Performance Comparison")
        plt.legend()
        plt.grid(axis="y", alpha=0.25)

        save_chart("analytics_comparison.png")

    return rows


# ============================================================
# 2. BENCHMARK PERUBAHAN DATA
# ============================================================

def process_changes(records):
    operations = ["insert", "update", "delete"]

    summaries = [
        r for r in records
        if r.get("operation") in [
            "insert_summary",
            "update_summary",
            "delete_summary"
        ]
    ]

    rows = []

    for record in summaries:
        samples = record.get("samples_seconds", [])

        if not samples or not record.get("passed", False):
            continue

        stats = sample_statistics(samples)

        rows.append({
            "run_id": record.get("run_id"),
            "operation": record["operation"].replace(
                "_summary", ""
            ),
            "system": record.get("system"),
            "system_label": SYSTEM_LABELS.get(
                record.get("system")
            ),
            "scenario_rows": record.get("scenario_rows"),
            "change_percent": record.get("change_percent"),
            "repeat_count": record.get("repeat_count"),
            **stats,
            "passed": record.get("passed"),
        })

    rows.sort(key=lambda r: (
        operations.index(r["operation"]),
        r["scenario_rows"],
        r["system"]
    ))

    write_csv(
        "changes_summary.csv",
        rows,
        [
            "run_id",
            "operation",
            "system",
            "system_label",
            "scenario_rows",
            "change_percent",
            "repeat_count",
            "sample_count",
            "minimum_seconds",
            "maximum_seconds",
            "mean_seconds",
            "median_seconds",
            "stddev_seconds",
            "passed",
        ]
    )

    # Perbandingan median kedua sistem
    comparisons = []

    scenarios = sorted(set(
        (r["operation"], r["scenario_rows"])
        for r in rows
    ))

    for operation, scenario_rows in scenarios:
        iceberg = next(
            (
                r["median_seconds"] for r in rows
                if r["operation"] == operation
                and r["scenario_rows"] == scenario_rows
                and r["system"] == "iceberg"
            ),
            None
        )

        parquet = next(
            (
                r["median_seconds"] for r in rows
                if r["operation"] == operation
                and r["scenario_rows"] == scenario_rows
                and r["system"] == "parquet"
            ),
            None
        )

        if iceberg is None or parquet is None:
            continue

        comparisons.append({
            "operation": operation,
            "scenario_rows": scenario_rows,
            "iceberg_median_seconds": iceberg,
            "parquet_median_seconds": parquet,
            "iceberg_faster_percent": speed_difference(
                iceberg, parquet
            ),
            "faster_system": (
                "iceberg" if iceberg < parquet
                else "parquet" if parquet < iceberg
                else "equal"
            ),
        })

    write_csv(
        "changes_comparison.csv",
        comparisons,
        [
            "operation",
            "scenario_rows",
            "iceberg_median_seconds",
            "parquet_median_seconds",
            "iceberg_faster_percent",
            "faster_system",
        ]
    )

    # Tiga grafik terpisah
    for operation in operations:
        selected = [
            r for r in comparisons
            if r["operation"] == operation
        ]

        if not selected:
            continue

        labels = [
            f"{r['scenario_rows']:,}"
            for r in selected
        ]

        iceberg_values = [
            r["iceberg_median_seconds"]
            for r in selected
        ]

        parquet_values = [
            r["parquet_median_seconds"]
            for r in selected
        ]

        x = list(range(len(labels)))
        width = 0.36

        plt.figure(figsize=(10, 6))
        plt.bar(
            [i - width / 2 for i in x],
            iceberg_values,
            width,
            label="MinIO + Iceberg"
        )
        plt.bar(
            [i + width / 2 for i in x],
            parquet_values,
            width,
            label="HDFS + Parquet"
        )

        plt.xticks(x, labels)
        plt.xlabel("Number of changed rows")
        plt.ylabel("Median execution time (seconds)")
        plt.title(
            f"{operation.upper()} Performance Comparison"
        )
        plt.legend()
        plt.grid(axis="y", alpha=0.25)

        save_chart(f"{operation}_comparison.png")

    return rows, comparisons


# ============================================================
# 3. VALIDASI DATASET
# ============================================================

def process_validation(records):
    validations = [
        r for r in records
        if r.get("operation") == "validation"
    ]

    rows = []

    for record in validations:
        systems = record.get("systems", {})

        for system, values in systems.items():
            rows.append({
                "run_id": record.get("run_id"),
                "system": system,
                "system_label": SYSTEM_LABELS.get(system),
                "rows": values.get("rows"),
                "distinct_ids": values.get("distinct_ids"),
                "probability_sum": values.get("probability_sum"),
                "probability_avg": values.get("probability_avg"),
                "passed": record.get("passed"),
            })

    write_csv(
        "validation_summary.csv",
        rows,
        [
            "run_id",
            "system",
            "system_label",
            "rows",
            "distinct_ids",
            "probability_sum",
            "probability_avg",
            "passed",
        ]
    )

    return rows


# ============================================================
# 4. RIWAYAT PERUBAHAN DATA
# ============================================================

def process_history(records):
    history_records = [
        r for r in records
        if "history" in str(r.get("operation", "")).lower()
        or "history" in str(r.get("mode", "")).lower()
    ]

    rows = []

    for record in history_records:
        rows.append({
            "run_id": record.get("run_id"),
            "operation": record.get("operation"),
            "system": record.get("system"),
            "passed": record.get("passed"),
            "timestamp_utc": record.get("timestamp_utc"),
            "details_json": json.dumps(
                record,
                ensure_ascii=False
            ),
        })

    if not rows:
        rows.append({
            "run_id": "",
            "operation": "history_not_available",
            "system": "",
            "passed": "",
            "timestamp_utc": "",
            "details_json": (
                "Belum ditemukan record benchmark history "
                "di results/runs."
            ),
        })

        print(
            "PERHATIAN: Data history belum ditemukan. "
            "Grafik history tidak dibuat."
        )

    write_csv(
        "history_summary.csv",
        rows,
        [
            "run_id",
            "operation",
            "system",
            "passed",
            "timestamp_utc",
            "details_json",
        ]
    )

    return rows


# ============================================================
# 5. RINGKASAN KESELURUHAN
# ============================================================

def process_overall(analytics, changes, validation):
    rows = []

    for item in analytics:
        rows.append({
            "category": "analytics",
            "test": item["query"],
            "scenario_rows": "",
            "iceberg_median_seconds": (
                item["median_seconds"]
                if item["system"] == "iceberg" else ""
            ),
            "parquet_median_seconds": (
                item["median_seconds"]
                if item["system"] == "parquet" else ""
            ),
        })

    # Gabungkan pasangan sistem per query
    combined = {}

    for item in analytics:
        combined.setdefault(item["query"], {})
        combined[item["query"]][item["system"]] = (
            item["median_seconds"]
        )

    rows = []

    for query, values in combined.items():
        iceberg = values.get("iceberg")
        parquet = values.get("parquet")

        rows.append({
            "category": "analytics",
            "test": query,
            "scenario_rows": "",
            "iceberg_median_seconds": iceberg,
            "parquet_median_seconds": parquet,
            "iceberg_faster_percent": (
                speed_difference(iceberg, parquet)
                if iceberg is not None and parquet is not None
                else ""
            ),
        })

    # Pasangan hasil perubahan data
    change_pairs = {}

    for item in changes:
        key = (
            item["operation"],
            item["scenario_rows"]
        )
        change_pairs.setdefault(key, {})
        change_pairs[key][item["system"]] = (
            item["median_seconds"]
        )

    for (operation, scenario_rows), values in change_pairs.items():
        iceberg = values.get("iceberg")
        parquet = values.get("parquet")

        rows.append({
            "category": operation,
            "test": operation,
            "scenario_rows": scenario_rows,
            "iceberg_median_seconds": iceberg,
            "parquet_median_seconds": parquet,
            "iceberg_faster_percent": (
                speed_difference(iceberg, parquet)
                if iceberg is not None and parquet is not None
                else ""
            ),
        })

    write_csv(
        "overall_summary.csv",
        rows,
        [
            "category",
            "test",
            "scenario_rows",
            "iceberg_median_seconds",
            "parquet_median_seconds",
            "iceberg_faster_percent",
        ]
    )

    passed_count = sum(
        1 for r in validation
        if r.get("passed") is True
    )

    status = {
        "analytics_summary_records": len(analytics),
        "changes_summary_records": len(changes),
        "validation_records": len(validation),
        "validation_systems_passed": passed_count,
        "history_records_available": any(
            r.get("operation") != "history_not_available"
            for r in process_history_cache
        ),
    }

    with (REPORT_DIR / "report_status.json").open(
        "w",
        encoding="utf-8"
    ) as file:
        json.dump(status, file, indent=2, ensure_ascii=False)


# ============================================================
# MAIN
# ============================================================

process_history_cache = []


def main():
    CSV_DIR.mkdir(parents=True, exist_ok=True)
    CHART_DIR.mkdir(parents=True, exist_ok=True)

    if not INPUT_DIR.exists():
        raise FileNotFoundError(
            f"Folder input tidak ditemukan: {INPUT_DIR}"
        )

    records = read_all_records()

    if not records:
        print("Tidak ada data JSONL.")
        return

    print("\nMemproses benchmark analitik...")
    analytics = process_analytics(records)

    print("\nMemproses benchmark perubahan data...")
    changes, _ = process_changes(records)

    print("\nMemproses validasi...")
    validation = process_validation(records)

    print("\nMemproses riwayat perubahan...")
    history = process_history(records)
    process_history_cache.extend(history)

    print("\nMembuat ringkasan keseluruhan...")
    process_overall(analytics, changes, validation)

    print("\n" + "=" * 60)
    print("GENERATE REPORT SELESAI")
    print("=" * 60)
    print("CSV    :", CSV_DIR)
    print("Grafik :", CHART_DIR)
    print("Status :", REPORT_DIR / "report_status.json")


if __name__ == "__main__":
    main()
