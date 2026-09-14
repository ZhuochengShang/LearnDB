#!/usr/bin/env python3
"""Run the preserved learning examples against the prepared TPC-H SF0.1 files."""

import argparse
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "results" / "learning"
EXAMPLES = [
    ("01_sql", r"\|\s*3\s*\|"),
    ("02_parquet", r"\|\s*150000\s*\|"),
    ("03_plans", r"Total output rows: 96407\b"),
    ("04_partitions", r"Total output rows: 96407\b"),
    ("05_memory_store", r"Total output rows: 96407\b"),
    ("06_query_request", r"Total output rows: 96407\b"),
    ("07_partition_tasks", r"Total output rows: 96407\b"),
    ("08_worker", r"Total output rows: 96407\b"),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("examples", nargs="*", help="Optional example names; omit to run all lessons")
    selected = parser.parse_args().examples
    unknown = set(selected) - {name for name, _ in EXAMPLES}
    if unknown:
        parser.error("Unknown examples: " + ", ".join(sorted(unknown)))
    OUTPUT.mkdir(parents=True, exist_ok=True)
    results = []
    for name, expected in EXAMPLES:
        if selected and name not in selected:
            continue
        print(f"Running {name}...", flush=True)
        command = [str(ROOT / "lab"), "cargo", "run", "--locked", "--offline", "--example", name]
        run = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        (OUTPUT / f"{name}.log").write_text(run.stdout)
        passed = run.returncode == 0 and re.search(expected, run.stdout) is not None
        if name in ("05_memory_store", "06_query_request", "07_partition_tasks", "08_worker"):
            passed = passed and "Stored blocks after transfer: 0" in run.stdout
        if name in ("06_query_request", "07_partition_tasks", "08_worker"):
            passed = passed and "Query ID: 1" in run.stdout and "Result for query 1:" in run.stdout
        if name in ("07_partition_tasks", "08_worker"):
            count = re.search(r"Output partitions: (\d+)", run.stdout)
            dispatched = re.findall(r"Query (\d+): Running task (\d+), stage (\d+), partition (\d+)", run.stdout)
            expected_tasks = [("1", str(p), "0", str(p)) for p in range(int(count[1]))] if count else []
            passed = passed and count is not None and dispatched == expected_tasks
        results.append({"example": name, "passed": passed, "exit_code": run.returncode, "log": f"{name}.log"})
        (OUTPUT / "verification.json").write_text(json.dumps(results, indent=2) + "\n")
        print(f"{'PASS' if passed else 'FAIL'}: {name}", flush=True)
        if not passed:
            raise SystemExit(f"See results/learning/{name}.log. No later lesson was verified.")
    print(f"All {len(results)} selected learning examples passed. Evidence: results/learning/verification.json")


if __name__ == "__main__":
    main()
