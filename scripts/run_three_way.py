"""Run from the repository root with Python 3, Maven and Java 17."""
import csv
import statistics
import subprocess
from datetime import datetime
from pathlib import Path

out = Path("results") / datetime.now().strftime("three-way-%Y%m%d-%H%M%S")
out.mkdir(exist_ok=False)
print(out, flush=True)
cp = out.resolve() / "cp.txt"
with (out / "build.log").open("w") as log:
    subprocess.run(["mvn", "-B", "-ntp", "test-compile", "dependency:build-classpath",
                    "-Dmdep.includeScope=test", "-Dmdep.outputFile=" + str(cp)],
                   stdout=log, stderr=subprocess.STDOUT, check=True)
classpath = "target/test-classes:target/classes:" + cp.read_text().strip()
summary = ["# Three-way comparison", "", "Median total seconds over ten measured batches (three repetitions).",
           "", "| Customers | Updates/batch | Streaming | Batch | H2 |", "|---:|---:|---:|---:|---:|"]
records = []
engines = ["flink", "batch", "h2"]
for customers in (2000, 20000):
    for size in (100, 1000):
        totals = {k: [] for k in engines}
        hashes = set()
        for rep in range(1, 4):
            run = out / f"c{customers}-b{size}-r{rep}"
            print(run.name, flush=True)
            with run.with_suffix(".log").open("w") as log:
                subprocess.run(["java", "-Xmx6g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
                                "-cp", classpath, "q10.FlinkBatchBenchmark", str(run),
                                str(customers), str(size), str(rep), "10"],
                               stdout=log, stderr=subprocess.STDOUT, check=True, timeout=900)
            with (run / "metrics.csv").open() as f:
                rows = list(csv.DictReader(f))
            hashes.update(r["input_sha256"] for r in rows)
            if len(hashes) != 1 or len(rows) != 36:
                raise ValueError(run)
            for i in range(12):
                group = [r for r in rows if int(r["stage"]) == i]
                if {r["engine"] for r in group} != set(engines) or len({r["sha256"] for r in group}) != 1:
                    raise ValueError((run, i))
            records.extend(rows)
            for k in engines:
                times = [float(r["elapsed_seconds"]) for r in rows if r["engine"] == k and r["phase"] == "measured"]
                if len(times) != 10:
                    raise ValueError(run)
                totals[k].append(sum(times))
        summary.append(f"| {customers} | {size} | " + " | ".join(
            f"{statistics.median(totals[k]):.4f}" for k in engines) + " |")
with (out / "metrics.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=records[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(records)
summary.extend(["", "144 matching boundaries including 120 measured. See scripts/THREE_WAY.md for timing limits."])
(out / "summary.md").write_text("\n".join(summary) + "\n")
print("\n".join(summary))
