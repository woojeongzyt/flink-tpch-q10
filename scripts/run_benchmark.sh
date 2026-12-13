#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mvn -B -ntp compile
mkdir -p results
out=$(mktemp -d results/benchmark-XXXXXX)
printf '结果目录：%s\n' "$out"
printf 'run parallelism input output_changes seconds events_per_second\n' > "$out/metrics.txt"

for run in 1 2 3; do
    case "$run" in
        1) order=(1 2 4) ;;
        2) order=(2 4 1) ;;
        3) order=(4 1 2) ;;
    esac

    for p in "${order[@]}"; do
        printf '正在运行第 %s 轮，并行度 %s\n' "$run" "$p"
        prefix="$out/run-${run}-p${p}"

        if ! mvn -B -ntp exec:exec \
            "-Dexec.args=-classpath %classpath q10.Main data/benchmark.tsv 1993-10-01 $p" \
            > "$prefix.log" 2> "$prefix.stderr.log"; then
            tail -n 25 "$prefix.log" "$prefix.stderr.log"
            exit 1
        fi

        grep '^[+]I\[' "$prefix.log" > "$prefix.top20"
        if [[ $(wc -l < "$prefix.top20") -ne 20 ]]; then
            printf '预期 20 条榜单记录，请检查 %s.log\n' "$prefix"
            exit 1
        fi
        diff -u "$out/run-1-p1.top20" "$prefix.top20"

        awk -v run="$run" '
            /^parallelism=/ {
                printf "%s", run
                for (i = 1; i <= NF; i++) {
                    split($i, field, "=")
                    printf " %s", field[2]
                }
                print ""
                found = 1
            }
            END { if (!found) exit 1 }
        ' "$prefix.log" | tee -a "$out/metrics.txt"
    done
done

printf '\n九次最终 Top 20 完全一致。性能汇总如下：\n'
cat "$out/metrics.txt"
