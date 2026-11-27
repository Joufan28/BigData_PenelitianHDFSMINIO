import json
from pathlib import Path

folder = Path("results/runs")

for path in sorted(folder.glob("*.jsonl")):
    print("\n" + "=" * 65)
    print("FILE:", path.name)
    print("=" * 65)

    shown = set()

    with path.open(encoding="utf-8") as f:
        for line in f:
            try:
                data = json.loads(line)
            except json.JSONDecodeError:
                continue

            operation = data.get("operation", "unknown")

            if operation not in shown:
                shown.add(operation)

                print("\nOPERATION:", operation)
                print(json.dumps(
                    data,
                    indent=2,
                    ensure_ascii=False
                ))
