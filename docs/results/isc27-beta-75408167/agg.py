"""isc27-beta re-run: aggregate the per-run rows by cell and list per-run validity flags.

    python3 agg.py            (writes cells.csv and validity.md next to this file)

Inputs (one row per run, evaluation/collect.py on the database node):
    runs_wide/isc27-beta.csv              every run of campaign-isc27-beta whose final outcome is ok
    runs_wide/isc27-rerun-ps-hier270.csv  the P/S Hier-270 cells, taken from campaign-isc27-rerun
A cell is the run's parent directory name. No run is withdrawn here; paper-level exclusions are
listed in README.md.
"""
import csv
import math
import os
import statistics
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCES = {
    "isc27-beta": "runs_wide/isc27-beta.csv",
    "isc27-rerun": "runs_wide/isc27-rerun-ps-hier270.csv",
}
SKIP = {"root", "run_dir", "campaign"}


def num(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(x) else x


def cell_run(run_dir):
    parts = run_dir.rstrip("/").split("/")
    return parts[-2], parts[-1]


def main():
    rows = []
    for src, rel in SOURCES.items():
        with open(os.path.join(HERE, rel)) as fh:
            for r in csv.DictReader(fh):
                cell, run = cell_run(r["run_dir"])
                rows.append((src, cell, run, r))

    by_cell = defaultdict(list)
    for src, cell, run, r in rows:
        by_cell[(src, cell)].append(r)

    out = []
    for (src, cell), rs in sorted(by_cell.items()):
        rec = {"source": src, "cell": cell, "n_runs": len(rs)}
        for k in rs[0]:
            if k in SKIP:
                continue
            vals = [x for x in (num(r.get(k)) for r in rs) if x is not None]
            if not vals:
                continue
            rec[f"{k}_mean"] = round(statistics.mean(vals), 6)
            rec[f"{k}_sd"] = round(statistics.stdev(vals), 6) if len(vals) > 1 else ""
            rec[f"{k}_n"] = len(vals)
        out.append(rec)
    keys = ["source", "cell", "n_runs"]
    for rec in out:
        keys += [k for k in rec if k not in keys]
    with open(os.path.join(HERE, "cells.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=keys)
        w.writeheader()
        w.writerows(out)

    flagged = []
    for src, cell, run, r in rows:
        flags = []
        comp = num(r.get("completion_pct"))
        if comp is None:
            comp = num(r.get("completion_pct_of_seen"))
        if comp is None or comp < 100:
            flags.append(f"completed {comp} %")
        twice = num(r.get("jobs_executed_twice"))
        if twice is None or twice > 0:
            flags.append(f"jobs executed twice: {r.get('jobs_executed_twice')!r}")
        dropped = num(r.get("msgs_dropped"))
        if dropped:
            flags.append(f"sends dropped ({int(dropped):,})")
        restarts = num(r.get("restarts_total"))
        if restarts:
            flags.append(f"restarts ({int(restarts)})")
        if flags:
            flagged.append((src, cell, run, "; ".join(flags)))

    with open(os.path.join(HERE, "validity.md"), "w") as fh:
        fh.write("# Validity, per run (written by agg.py)\n\n")
        fh.write(f"{len(rows)} runs in {len(by_cell)} cells; {len(flagged)} runs flagged. "
                 "Completion is measured against the jobs the run saw (`completion_pct_of_seen`; the "
                 "declared job count is not recorded per run), and a job counts as completed when it "
                 "finished, whatever its exit status: injected failures (`exit_failures`) are not "
                 "flagged here. Within that definition, every run completed every job it saw and none "
                 "executed a job twice unless listed with that flag below. A job retired by the leaves "
                 "as infeasible is not counted as completed (job 3067 in "
                 "e8-hier990-snow-linucb-shared/run02, see README.md). Dropped sends and restarts are "
                 "reported, not errors.\n\n")
        fh.write("| source | cell | run | flags |\n|---|---|---|---|\n")
        for f in flagged:
            fh.write("| " + " | ".join(f) + " |\n")
    print(f"{len(rows)} runs, {len(by_cell)} cells, {len(flagged)} flagged")


if __name__ == "__main__":
    main()
