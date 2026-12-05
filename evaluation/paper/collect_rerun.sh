#!/bin/bash
# Collect the ISC'27 re-run (campaigns/isc27-rerun/isc27-rerun.yml) on the database node, as root.
#
#   cd /root/SwarmAgents && bash evaluation/paper/collect_rerun.sh [campaign-out] [out]
#
# Defaults: runs/campaign-isc27-rerun -> /root/collect-rerun. Same code paths as collect_frozen.sh,
# over the one campaign directory that holds every re-run cell:
#
#   <out>/isc27-rerun/runs_wide.csv ...        evaluation/collect.py (also job_rtt.csv, decisions.csv)
#   <out>/isc27-rerun/events_summary.csv       outage / partition / requeue (failure_summary.py)
#   <out>/e3a-isc27-rerun/{per_run,cells}.csv  RTT bins (e3a.py)
#   <out>/isc27-rerun/{timecourse,events,workday}.csv   delegation time course (timecourse.py)
#   <out>/isc27-rerun/t6_per_workflow.csv      real workflows against Pegasus (t6_compare.py), both
#                                              mixed cells (Hier-90 on mixed_1800_wf, Hier-30 on mixed_600_wf)
#
# Runs on a partial campaign too. Ends with <out>.tgz; evaluation/paper/build.py reads the unpacked
# tree through evaluation/paper/manifest_rerun.yml.
set -u
cd "$(dirname "$0")/../.."
RUN=${1:-runs/campaign-isc27-rerun}
OUT=${2:-/root/collect-rerun}
PY=${PY:-python3.11}
N=isc27-rerun
mkdir -p "$OUT/$N"
export PYTHONPATH=$PWD
note() { echo "[$(date -u '+%F %T')] $*" | tee -a "$OUT/collect.log"; }

note "collect $RUN"
$PY evaluation/collect.py --root "$RUN" --out "$OUT/$N" > "$OUT/$N.collect.log" 2>&1 \
    || note "collect FAILED (see $OUT/$N.collect.log)"
$PY evaluation/paper/failure_summary.py "$RUN" > "$OUT/$N/events_summary.csv" 2>> "$OUT/$N.collect.log" \
    || note "failure_summary FAILED"
if [ -s "$OUT/$N/job_rtt.csv" ]; then
    $PY docs/results/e3a-c125ed8c/e3a.py "$OUT/$N/job_rtt.csv" "$OUT/e3a-$N" > "$OUT/e3a-$N.md" 2>&1 \
        || note "e3a FAILED"
fi
note "delegation time course"
$PY docs/results/e2-c9c980b8/timecourse.py "$RUN" "$OUT/$N" >> "$OUT/collect.log" 2>&1 \
    || note "timecourse FAILED"

note "T-6 compare on the mixed cells"
for spec in "e1-hier90-snow-mixed:/export/swarm-wf/mixed_1800_wf" "e6-hier30-snow-mixed:/export/swarm-wf/mixed_600_wf"; do
    c=${spec%%:*}; jobs=${spec#*:}
    for r in "$RUN/$c"/run[0-9][0-9]; do
        [ -d "$r" ] || continue
        k=$(basename "$r")
        $PY evaluation/t6_compare.py --jobs-dir "$jobs" --run "$r" \
            --out "$OUT/$N/t6/$c-$k" --container-startup-s 0.17 >> "$OUT/collect.log" 2>&1 \
            || note "t6_compare $c/$k FAILED"
    done
done
$PY - "$OUT/$N" <<'PY' || note "t6 concat FAILED"
import csv, sys
from pathlib import Path
root = Path(sys.argv[1]); rows = []
for f in sorted(root.glob("t6/*/t6_per_workflow.csv")):
    cell, _, run = f.parent.name.rpartition("-")
    for r in csv.DictReader(open(f)):
        rows.append({"cell": cell, "run": run, **r})
if rows:
    with open(root / "t6_per_workflow.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader(); w.writerows(rows)
PY

tar czf "$OUT.tgz" -C "$(dirname "$OUT")" "$(basename "$OUT")"
note "DONE -> $OUT.tgz"
