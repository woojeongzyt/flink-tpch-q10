"""Paired, checkpoint-delimited Flink vs persistent H2 full-Q10 executions.

No core sources or original correctness tests are changed. Every paired run uses
one JVM, rotates engine order, and compares ALL result fields at EVERY boundary.
"""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
from datetime import datetime


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--customers', default='2000,20000')
    ap.add_argument('--batch-sizes', default='100,1000')
    ap.add_argument('--repetitions', type=int, default=3)
    ap.add_argument('--batches', type=int, default=10)
    ap.add_argument('--parallelism', type=int, default=1)
    ap.add_argument('--checkpoint-ms', type=int, default=250)
    ap.add_argument('--output', type=Path)
    args = ap.parse_args()
    root = Path(__file__).resolve().parents[1]
    os.chdir(root)
    customers = [int(x) for x in args.customers.split(',')]
    sizes = [int(x) for x in args.batch_sizes.split(',')]
    if min(customers) < max(sizes) or min(sizes) < 1 or min(args.repetitions, args.batches, args.parallelism, args.checkpoint_ms) < 1:
        ap.error('Require customers >= batch size > 0 and positive run parameters')
    out = args.output or Path('results') / ('full-recomputation-' + datetime.now().strftime('%Y%m%d-%H%M%S'))
    out = out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    (out / 'protocol.md').write_text(PROTOCOL, encoding='utf-8')
    env = {'parameters': vars(args) | {'output': str(out)}, 'platform': platform.platform(),
           'cpu_count': os.cpu_count(), 'java_heap': '-Xmx6g',
           'git_head': subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
           'java_version': subprocess.run(['java', '-version'], capture_output=True, text=True).stderr,
           'maven_version': subprocess.check_output(['mvn', '-version'], text=True),
           'meminfo': Path('/proc/meminfo').read_text(), 'cpuinfo': Path('/proc/cpuinfo').read_text()}
    (out / 'environment.json').write_text(json.dumps(env, indent=2, default=str), encoding='utf-8')
    files = sorted([*Path('src').rglob('*'), Path(__file__), Path('pom.xml')])
    (out / 'source-sha256.txt').write_text('\n'.join(
        hashlib.sha256(p.read_bytes()).hexdigest() + '  ' + str(p.relative_to(root) if p.is_absolute() else p)
        for p in files if p.is_file()) + '\n', encoding='utf-8')
    cpfile = out / 'classpath.txt'
    with (out / 'build.log').open('w') as log:
        subprocess.run(['mvn', '-B', '-ntp', 'test-compile', 'dependency:build-classpath',
                        '-Dmdep.includeScope=test', '-Dmdep.outputFile=' + str(cpfile)],
                       stdout=log, stderr=subprocess.STDOUT, check=True)
    classpath = os.pathsep.join([str(root / 'target/test-classes'), str(root / 'target/classes'), cpfile.read_text().strip()])
    rows = []
    for n in customers:
        for size in sizes:
            for rep in range(1, args.repetitions + 1):
                run = out / f'c{n}-b{size}-p{args.parallelism}-r{rep}'
                print(f'Running {run.name}', flush=True)
                with (out / (run.name + '.log')).open('w') as log:
                    subprocess.run([shutil.which('java'), '-Xmx6g', '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn',
                                    '-cp', classpath, 'q10.FullRecomputationBenchmark', str(run), str(n), str(size),
                                    str(args.batches), str(args.parallelism), str(rep), str(args.checkpoint_ms)],
                                   stdout=log, stderr=subprocess.STDOUT, check=True, timeout=600)
                with (run / 'metrics.csv').open() as f:
                    current = list(csv.DictReader(f))
                if len(current) != 2 * (args.batches + 2):
                    raise AssertionError('Missing observations')
                for stage in range(args.batches + 2):
                    a, b = current[2 * stage:2 * stage + 2]
                    if a['sha256'] != b['sha256']:
                        raise AssertionError('Different result digests')
                rows.extend(current)
    with (out / 'metrics.csv').open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader(); writer.writerows(rows)
    # Identical workloads across repetitions, including stage comments.
    for n in customers:
        for size in sizes:
            hashes = [hashlib.sha256((out / f'c{n}-b{size}-p{args.parallelism}-r{r}/input.tsv').read_bytes()).hexdigest()
                      for r in range(1, args.repetitions + 1)]
            if len(set(hashes)) != 1:
                raise AssertionError('Workload changed between repetitions')
    summary = ['# Full recomputation comparison\n',
               'Times below are the median of per-repetition SUMS over measured batches, in seconds. '
               'Initial load and one warm-up batch are excluded. These are checkpoint-confirmed service times, '
               'not steady-state throughput or pure algorithm timings.\n',
               '| Customers | Batch | Initial events | Updates/run | Flink total (range) | H2 total (range) | H2 apply | H2 full SQL | H2/Flink paired ratio |',
               '| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |']
    aggregate = []
    for n in customers:
        for size in sizes:
            totals = {'flink': [], 'h2': [], 'apply': [], 'query': [], 'flink_initial': [], 'h2_initial': []}
            for rep in range(1, args.repetitions + 1):
                group = [r for r in rows if int(r['customers']) == n and int(r['batch_size']) == size and int(r['repetition']) == rep]
                for engine in ('flink', 'h2'):
                    measured = [r for r in group if r['engine'] == engine and r['phase'] == 'measured']
                    totals[engine].append(sum(float(r['elapsed_seconds']) for r in measured))
                    totals[engine + '_initial'].append(float(next(r['elapsed_seconds'] for r in group if r['engine'] == engine and r['phase'] == 'initial')))
                    if engine == 'h2':
                        totals['apply'].append(sum(float(r['apply_seconds']) for r in measured))
                        totals['query'].append(sum(float(r['query_seconds']) for r in measured))
            med = statistics.median
            ratios = [h / f for h, f in zip(totals['h2'], totals['flink'])]
            def cell(key):
                a = totals[key]
                return f'{med(a):.4f} ({min(a):.4f}--{max(a):.4f})'
            summary.append(f'| {n} | {size} | {25 + 13*n} | {size * args.batches} | {cell("flink")} | {cell("h2")} | {med(totals["apply"]):.4f} | {med(totals["query"]):.4f} | {med(ratios):.3f} |')
            aggregate.append({'customers': n, 'batch_size': size, 'totals': totals, 'paired_h2_over_flink': ratios})
    summary += ['', f'Accepted paired repetitions: {len(customers)*len(sizes)*args.repetitions}. '
                f'Full-row matched boundaries: {len(rows)//2}. Original fresh H2 oracle additionally checked initial/final states in every run.',
                '', 'H2/Flink below 1 means H2 was faster under this protocol. '
                'Read protocol.md before interpreting differences.']
    (out / 'summary.md').write_text('\n'.join(summary) + '\n', encoding='utf-8')
    (out / 'aggregate.json').write_text(json.dumps(aggregate, indent=2), encoding='utf-8')
    print(out, flush=True)
    print('\n'.join(summary), flush=True)


PROTOCOL = '''# Protocol

Each paired repetition starts a fresh JVM (-Xmx6g). Engine order alternates H2/Flink,
Flink/H2, H2/Flink. Each engine runs alone, sequentially, on the same host.
Parallelism defaults to 1; the H2 connection is single-threaded. Both engines use
exactly the same pre-parsed Events objects and batches. Input generation, parsing,
result equality assertions, logs, and teardown are outside all measured intervals.

Initial state: 25 nations, C customers, four orders/customer, two lines/order
(25+13*C insert events). One order/customer is outside the date range; each order
has one R line and one N line. Each subsequent batch has B events: cycle through
price/discount upserts, line-2 deletions, reinsertions, and order-date updates.
Keys shift every four batches; dates alternate exit/reentry by cycle. One update
batch warms each engine and is excluded, followed by ten measured batches by default.
The workload is deterministic, synthetic, not DBGEN/TPC-H certified. Input files,
SHA-256 and all full output rows are retained locally for every run.

H2 keeps the base tables across batches, using the original Q10Test schema, primary
keys, merge/delete semantics, snapshot.sql and row conversion. There are no added
secondary indexes or incremental materialized results. Prepared SQL is reused.
Each timed batch applies row operations, commits, executes the COMPLETE snapshot
query, fetches all output fields and materializes rank. Apply/commit and full-query
times are separately recorded. The one-time schema and initial query are separate.

Flink reuses the unchanged ContinuousRecoveryTest GatedSource and SnapshotSink, and
the production Q10.stream SQL. One job remains running across all batches. Sources
pause at exact per-table cumulative offsets. A boundary is accepted only when the
sink has a snapshot and completion callback for a checkpoint whose FOUR source
offsets exactly match the batch. Timed batch starts immediately before gate release
and ends when the driver observes that confirmation (polling 2 ms); it includes
processing, result materialization, checkpoint scheduling/alignment/state snapshots,
notification and polling delay. Checkpoint interval is recorded (default 250 ms).
Checkpoint state is written to a local filesystem under each run's checkpoints/
directory, avoiding the default memory-backed checkpoint's 5 MiB per-state limit.
Failure restart is disabled, so a failed job cannot silently yield accepted metrics.
Initial Flink setup starts before environment construction and includes planning,
local cluster startup, initial loading and the first boundary. It is reported
separately, not charged on every incremental batch. Both systems hold in-memory
base/operator state; H2 commit is not equivalent to Flink checkpoint durability.

Every boundary (initial, warm-up and measured) must match all nine H2/Flink result
fields, including decimal revenue and rank. Persistent H2 is also compared with the
original Q10Test.snapshot fresh-database oracle initially and finally, outside timers.
Initial setup and warm-up are recorded but excluded from update totals. Summary
uses medians/ranges of the SUM of measured-batch times per independent repetition;
batches in a single run are not treated as independent experimental replicates.

This is an application-level comparison between different engines and completion
protocols, not an isolated proof of the benefit of incremental algorithms. H2 has
in-process access and no distributed checkpoint; Flink pays checkpoint confirmation
and transport overhead. The small Top-20 output does not avoid H2's full SQL query.
Checkpoint latency can dominate small batches. H2 tuning, a same-engine batch
baseline, more warm-up, memory profiling, CPU time, real sources, and observation-
frequency sensitivity are not covered by this experiment. Do not compare these
update times directly with historical startup-inclusive Main.run timings.
'''

if __name__ == '__main__':
    main()
