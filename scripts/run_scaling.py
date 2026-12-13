import os
import csv, hashlib, json, platform, statistics, subprocess, sys, re
from pathlib import Path
from datetime import datetime
root = Path(__file__).resolve().parents[1]
out = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else root / "results" / ("scaling-" + datetime.now().strftime("%Y%m%d-%H%M%S"))
out.mkdir(exist_ok=True)
print(out, flush=True)
def call(args):
    return subprocess.run(args, cwd=root, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=True).stdout
(out / "environment.txt").write_text(call(["mvn", "-version"]) + call(["lscpu"]) + call(["free", "-h"]))
(out / "compile.log").write_text(call(["mvn", "-B", "-ntp", "compile"]))
sizes=[int(x) for x in os.environ.get("Q10_CUSTOMERS", "2000,10000,20000").split(",")]
records=[]
with (out / "metrics.csv").open("w", newline="") as f:
    writer=csv.DictWriter(f,fieldnames=["customers","run","parallelism","input","output_changes","seconds","events_per_second"])
    writer.writeheader()
    for size in sizes:
        data=out / (str(size)+".tsv")
        if not data.exists(): call(["python3", "scripts/generate_benchmark.py", str(data), str(size)])
        expected=None
        for run, order in enumerate([[1,2,4],[2,4,1],[4,1,2]],1):
            for p in order:
                print(f"customers={size} run={run} p={p}",flush=True)
                command=["mvn","-B","-ntp","exec:exec",f"-Dexec.args=-Xmx6g -classpath %classpath q10.Main {data} 1993-10-01 {p}"]
                logpath=out / f"c{size}-r{run}-p{p}.log"
                log=logpath.read_text() if logpath.exists() else ""
                if not re.search(r"parallelism=\d+ input=\d+ output_changes=\d+ seconds=[0-9.]+ events_per_second=[0-9.]+", log):
                    if logpath.exists(): logpath.rename(logpath.with_suffix(".mixed.log"))
                    with logpath.with_suffix(".stderr.log").open("w") as err:
                        result=subprocess.run(command,cwd=root,text=True,stdout=subprocess.PIPE,stderr=err,check=True)
                    log=result.stdout
                    logpath.write_text(log)
                rows=[line for line in log.splitlines() if line.startswith("+I[")]
                assert len(rows)==20, rows
                if expected is None: expected=rows
                assert rows==expected, "Top 20 differs across runs"
                (out / f"c{size}-r{run}-p{p}.top20").write_text("\n".join(rows)+"\n")
                metric=[line for line in log.splitlines() if line.startswith("parallelism=")]
                assert len(metric)==1
                values=dict(re.findall(r"(parallelism|input|output_changes|seconds|events_per_second)=([0-9.]+)", metric[0]))
                assert len(values)==5, metric[0]
                record={"customers":size,"run":run,**values}
                records.append(record);writer.writerow(record);f.flush()
    summary=["# Multi-scale performance results", "", "Synthetic data; NOT an official TPC-H benchmark.", "Timing includes environment creation, SQL planning, MiniCluster startup, execution and collection; excludes TSV reading, JVM startup and Maven startup.", "No warm-up exclusion. Three separate JVM runs per setting; rotated parallelism order. Same-machine local execution.", "", "| Customers | Events | Parallelism | Median seconds | Median events/s | Min seconds | Max seconds |", "|---:|---:|---:|---:|---:|---:|---:|"]
    for size in sizes:
        for p in [1,2,4]:
            group=[r for r in records if r["customers"]==size and int(r["parallelism"])==p]
            times=[float(r["seconds"]) for r in group]
            rates=[float(r["events_per_second"]) for r in group]
            summary.append(f"| {size} | {group[0]['input']} | {p} | {statistics.median(times):.3f} | {statistics.median(rates):.1f} | {min(times):.3f} | {max(times):.3f} |")
    (out / "summary.md").write_text("\n".join(summary)+"\n")
print((out / "summary.md").read_text(),flush=True)
