#!/usr/bin/env python3

import csv
import json
import statistics
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


# ==================================================
# KONFIGURASI FOLDER
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

INPUT_DIR = BASE_DIR / "results" / "runs"
OUTPUT_DIR = BASE_DIR / "results" / "summary"
CHART_DIR = OUTPUT_DIR / "charts"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
CHART_DIR.mkdir(parents=True, exist_ok=True)


# ==================================================
# MEMBACA FILE JSONL
# ==================================================

def read_jsonl(file_path):
    records = []

    with file_path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            line = line.strip()

            if not line:
                continue

            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                print(
                    f"[WARNING] JSON tidak valid: "
                    f"{file_path.name}, baris {line_number}"
                )

    return records


def load_all_records():
    all_records = []

    if not INPUT_DIR.exists():
        raise FileNotFoundError(
            f"Folder hasil benchmark tidak ditemukan: {INPUT_DIR}"
        )

    for file_path in sorted(INPUT_DIR.glob("*.jsonl")):
        records = read_jsonl(file_path)

        for record in records:
            record["_source_file"] = file_path.name

        all_records.extend(records)

        print(f"[READ] {file_path.name}: {len(records)} record")

    return all_records


# ==================================================
# STATISTIK SAMPEL
# ==================================================

def calculate_stats(samples):
    values = []

    for value in samples or []:
        try:
            number = float(value)

            if number >= 0:
                values.append(number)

        except (TypeError, ValueError):
            continue

    if not values:
        return {
            "sample_count": 0,
            "median_seconds": None,
            "mean_seconds": None,
            "min_seconds": None,
            "max_seconds": None,
            "stdev_seconds": None,
        }

    return {
        "sample_count": len(values),
        "median_seconds": statistics.median(values),
        "mean_seconds": statistics.mean(values),
        "min_seconds": min(values),
        "max_seconds": max(values),
        "stdev_seconds": (
            statistics.stdev(values) if len(values) > 1 else 0.0
        ),
    }


def normalize_record(record):
    samples = record.get("samples_seconds", [])
    stats = calculate_stats(samples)

    # Gunakan median dari sampel jika tersedia.
    # Jika tidak, gunakan median yang sudah disimpan benchmark.
    if stats["median_seconds"] is None:
        try:
            stats["median_seconds"] = float(
                record.get("median_seconds")
            )
        except (TypeError, ValueError):
            pass

    return {
        "source_file": record.get("_source_file", ""),
        "operation": record.get("operation", ""),
        "system": str(record.get("system", "")).lower(),
        "query": record.get("query", ""),
        "scenario_rows": record.get("scenario_rows", ""),
        "change_percent": record.get("change_percent", ""),
        "repeat_count": record.get("repeat_count", ""),
        "sample_count": stats["sample_count"],
        "median_seconds": stats["median_seconds"],
        "mean_seconds": stats["mean_seconds"],
        "min_seconds": stats["min_seconds"],
        "max_seconds": stats["max_seconds"],
        "stdev_seconds": stats["stdev_seconds"],
        "passed": record.get("passed", ""),
    }


# ==================================================
# MEMILIH SUMMARY TERBARU
# ==================================================

def select_latest_summaries(records, operations):
    """
    Untuk setiap jenis summary, ambil record dari file
    yang paling baru berdasarkan waktu modifikasi file.
    """

    candidates = {}

    for record in records:
        operation = record.get("operation", "")

        if operation not in operations:
            continue

        source = record.get("_source_file", "")
        file_path = INPUT_DIR / source

        try:
            modified_time = file_path.stat().st_mtime
        except OSError:
            modified_time = 0

        current = candidates.get(operation)

        if current is None or modified_time > current["mtime"]:
            candidates[operation] = {
                "mtime": modified_time,
                "source": source,
            }

    selected = []

    for record in records:
        operation = record.get("operation", "")

        if operation not in candidates:
            continue

        if record.get("_source_file") == candidates[operation]["source"]:
            selected.append(normalize_record(record))

    return selected


# ==================================================
# MENYIMPAN CSV
# ==================================================

def write_csv(file_path, rows):
    if not rows:
        print(f"[SKIP] Tidak ada data untuk {file_path.name}")
        return

    fieldnames = list(rows[0].keys())

    with file_path.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(rows)

    print(f"[CSV] {file_path}")


# ==================================================
# MEMBUAT TABEL PERBANDINGAN
# ==================================================

def create_comparison(analytics_rows, changes_rows):
    all_rows = analytics_rows + changes_rows
    comparison_rows = []

    grouped = {}

    for row in all_rows:
        operation = row["operation"]

        if operation == "analytics_summary":
            key = (
                "ANALYTICS",
                row["query"],
            )
        else:
            key = (
                operation.replace("_summary", "").upper(),
                row["scenario_rows"],
            )

        grouped.setdefault(key, {})
        grouped[key][row["system"]] = row

    for key, systems in grouped.items():
        iceberg = systems.get("iceberg")
        parquet = systems.get("parquet")

        if not iceberg or not parquet:
            continue

        iceberg_time = iceberg["median_seconds"]
        parquet_time = parquet["median_seconds"]

        if iceberg_time is None or parquet_time is None:
            continue

        # Nilai positif berarti Iceberg lebih cepat.
        # Nilai negatif berarti Parquet lebih cepat.
        improvement = (
            (parquet_time - iceberg_time) / parquet_time * 100
            if parquet_time > 0 else 0
        )

        comparison_rows.append({
            "test": key[0],
            "scenario": key[1],
            "iceberg_median_seconds": iceberg_time,
            "parquet_median_seconds": parquet_time,
            "iceberg_improvement_percent": improvement,
            "faster_system": (
                "iceberg"
                if iceberg_time < parquet_time
                else "parquet"
                if parquet_time < iceberg_time
                else "equal"
            ),
        })

    return comparison_rows


# ==================================================
# GRAFIK ANALITIK
# ==================================================

def create_analytics_chart(rows):
    if not rows:
        print("[SKIP] Data analitik belum tersedia.")
        return

    queries = sorted(set(row["query"] for row in rows))

    iceberg_values = []
    parquet_values = []

    for query in queries:
        matching = [
            row for row in rows
            if row["query"] == query
        ]

        systems = {
            row["system"]: row["median_seconds"]
            for row in matching
        }

        iceberg_values.append(systems.get("iceberg", 0))
        parquet_values.append(systems.get("parquet", 0))

    x = list(range(len(queries)))
    width = 0.36

    fig, ax = plt.subplots(figsize=(11, 6))

    ax.bar(
        [i - width / 2 for i in x],
        iceberg_values,
        width,
        label="Iceberg"
    )

    ax.bar(
        [i + width / 2 for i in x],
        parquet_values,
        width,
        label="Parquet"
    )

    ax.set_title("Analytical Query Performance")
    ax.set_xlabel("Query")
    ax.set_ylabel("Median Execution Time (seconds)")
    ax.set_xticks(x)
    ax.set_xticklabels(queries, rotation=20, ha="right")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)

    fig.tight_layout()

    output = CHART_DIR / "analytics_comparison.png"
    fig.savefig(output, dpi=200)
    plt.close(fig)

    print(f"[CHART] {output}")


# ==================================================
# GRAFIK INSERT, UPDATE, DELETE
# ==================================================

def create_change_chart(rows, operation):
    selected = [
        row for row in rows
        if row["operation"] == f"{operation}_summary"
    ]

    if not selected:
        print(f"[SKIP] Data {operation.upper()} belum tersedia.")
        return

    selected.sort(
        key=lambda row: int(row["scenario_rows"])
    )

    iceberg = [
        row for row in selected
        if row["system"] == "iceberg"
    ]

    parquet = [
        row for row in selected
        if row["system"] == "parquet"
    ]

    iceberg.sort(key=lambda row: int(row["scenario_rows"]))
    parquet.sort(key=lambda row: int(row["scenario_rows"]))

    x_iceberg = [
        int(row["scenario_rows"]) for row in iceberg
    ]

    y_iceberg = [
        row["median_seconds"] for row in iceberg
    ]

    x_parquet = [
        int(row["scenario_rows"]) for row in parquet
    ]

    y_parquet = [
        row["median_seconds"] for row in parquet
    ]

    fig, ax = plt.subplots(figsize=(10, 6))

    ax.plot(
        x_iceberg,
        y_iceberg,
        marker="o",
        label="Iceberg"
    )

    ax.plot(
        x_parquet,
        y_parquet,
        marker="s",
        label="Parquet"
    )

    ax.set_title(f"{operation.upper()} Performance")
    ax.set_xlabel("Number of Changed Rows")
    ax.set_ylabel("Median Execution Time (seconds)")
    ax.set_xscale("log")
    ax.legend()
    ax.grid(True, alpha=0.3)

    fig.tight_layout()

    output = CHART_DIR / f"{operation}_comparison.png"
    fig.savefig(output, dpi=200)
    plt.close(fig)

    print(f"[CHART] {output}")


# ==================================================
# GRAFIK PERSENTASE KEUNGGULAN
# ==================================================

def create_improvement_chart(comparison_rows):
    selected = [
        row for row in comparison_rows
        if row["test"] in ("INSERT", "UPDATE", "DELETE")
    ]

    if not selected:
        return

    operations = ["INSERT", "UPDATE", "DELETE"]

    fig, axes = plt.subplots(
        1, 3,
        figsize=(15, 5)
    )

    for ax, operation in zip(axes, operations):
        data = [
            row for row in selected
            if row["test"] == operation
        ]

        data.sort(key=lambda row: int(row["scenario"]))

        if not data:
            ax.set_title(operation)
            continue

        x_labels = [
            f"{int(row['scenario']):,}"
            for row in data
        ]

        values = [
            row["iceberg_improvement_percent"]
            for row in data
        ]

        ax.bar(x_labels, values)
        ax.axhline(0, linewidth=1)
        ax.set_title(operation)
        ax.set_xlabel("Changed Rows")
        ax.set_ylabel("Iceberg Improvement (%)")
        ax.tick_params(axis="x", rotation=45)
        ax.grid(axis="y", alpha=0.3)

    fig.suptitle(
        "Relative Performance: Iceberg vs Parquet"
    )

    fig.tight_layout()

    output = CHART_DIR / "changes_improvement.png"
    fig.savefig(output, dpi=200)
    plt.close(fig)

    print(f"[CHART] {output}")


# ==================================================
# MAIN
# ==================================================

def main():
    print("\n========== BENCHMARK REPORT ==========\n")

    records = load_all_records()

    analytics_operations = {
        "analytics_summary"
    }

    changes_operations = {
        "insert_summary",
        "update_summary",
        "delete_summary",
    }

    analytics_rows = select_latest_summaries(
        records,
        analytics_operations
    )

    changes_rows = select_latest_summaries(
        records,
        changes_operations
    )

    # CSV ringkasan
    write_csv(
        OUTPUT_DIR / "analytics_summary.csv",
        analytics_rows
    )

    write_csv(
        OUTPUT_DIR / "changes_summary.csv",
        changes_rows
    )

    # CSV perbandingan langsung
    comparison_rows = create_comparison(
        analytics_rows,
        changes_rows
    )

    write_csv(
        OUTPUT_DIR / "comparison_summary.csv",
        comparison_rows
    )

    # Grafik analitik
    create_analytics_chart(analytics_rows)

    # Grafik perubahan data
    for operation in ("insert", "update", "delete"):
        create_change_chart(
            changes_rows,
            operation
        )

    # Grafik persentase keunggulan
    create_improvement_chart(comparison_rows)

    # Pemeriksaan hasil history
    history_records = [
        record for record in records
        if "history" in str(
            record.get("operation", "")
        ).lower()
    ]

    history_status = OUTPUT_DIR / "history_status.txt"

    with history_status.open("w", encoding="utf-8") as file:
        if history_records:
            file.write(
                f"Ditemukan {len(history_records)} record "
                "yang berkaitan dengan history.\n"
            )
            file.write(
                "Perlu pemeriksaan struktur record sebelum "
                "membuat ringkasan history.\n"
            )
        else:
            file.write(
                "Belum ditemukan record benchmark history.\n"
                "Jalankan benchmark_history.py terlebih dahulu.\n"
            )

    # Ringkasan terminal
    print("\n========== HASIL PEMROSESAN ==========")
    print(f"Analytics summary : {len(analytics_rows)}")
    print(f"Changes summary   : {len(changes_rows)}")
    print(f"Comparison rows   : {len(comparison_rows)}")
    print(f"History records   : {len(history_records)}")
    print(f"\nOutput folder     : {OUTPUT_DIR}")
    print(f"Chart folder      : {CHART_DIR}")
    print("\nSelesai.\n")


if __name__ == "__main__":
    main()
