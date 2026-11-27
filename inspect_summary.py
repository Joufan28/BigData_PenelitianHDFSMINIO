import json
from pathlib import Path
from collections import Counter

folder = Path("results/runs")

for path in sorted(folder.glob("*.jsonl")):
    records = []

    with path.open(encoding="utf-8") as f:
        for line in f:
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                continue

    print("\n" + "=" * 70)
    print("FILE:", path.name)
    print("=" * 70)

    counts = Counter(
        record.get("operation", "unknown")
        for record in records
    )

    print("\nJUMLAH RECORD:")
    for operation, count in sorted(counts.items()):
        print(f"{operation}: {count}")

    print("\nDETAIL SUMMARY:")
    for record in records:
        operation = record.get("operation", "")

        if "summary" in operation or operation == "history":
            print(json.dumps(
                record,
                indent=2,
                ensure_ascii=False
            ))
