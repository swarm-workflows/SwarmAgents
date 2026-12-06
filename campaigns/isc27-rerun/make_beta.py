#!/usr/bin/env python3
"""Generate the ISC'27 beta_full_coverage re-run campaign (2026-12-06) and its configs.

    python3 campaigns/isc27-rerun/make_beta.py --beta-full-coverage N

Why: every Snow setting in isc27-rerun.yml came from tuning on a 20-agent flat mesh (k=10,
beta=6). In a group of k+1 agents or fewer, k covers every peer, so each round is all-to-all
and the large beta guards against a sampling error that cannot occur. Code 355e8a01+ adds
consensus.snow.beta_full_coverage: the beta for a decision whose every round reached every
live peer. N = 2, picked by the smoke pass in campaigns/smoke-beta (S/S Hier-90 burst, one
run each on code d63383e0; sched-latency p95 10.4 s at beta 6 everywhere, 7.2 s at N=3, 5.3 s
at N=2; 0 jobs run twice, 0 abandoned, 0 finalize_lost in all three). Sampled groups (the mesh, the 27-coordinator tier at
Hier-270, the 22-agent top tier at 990) still commit at beta=6, so the change is exactly one
parameter, in small groups only.

Cells are taken from isc27-rerun.yml and isc27-rerun-extra.yml, names unchanged, into a new
output dir (runs/campaign-isc27-beta). Every cell whose base config runs Snow at any tier gets
a derived config that is its source plus beta_full_coverage N and nothing else. PBFT cells keep
their configs. Not re-run (kept from isc27-rerun):
  * every PBFT cell already done (frozen PBFT runs);
  * P/S at Hier-270: its Snow tier is 27 coordinators, which samples, so beta_full_coverage
    never applies and the code path is unchanged.
Hier-990 (RQ4) runs last, on 124 hosts at 8 agents per host with spread-coordinators placement
(code 4f76b9f5), both engines: block placement at 11 per host put all 22 top-tier coordinators
on two VMs.

run_test.py's cleanup deletes agent_hosts.txt when a run names another hosts file, so the
990 cells remove it; keep a copy (the database node has /root/agent_hosts.txt.keep-90).

Order: RQ3, RQ5, RQ1/RQ2 hierarchy, flat mesh, E3a-c variants, extra cells, RQ4.
Outputs are regenerated, never edited.
"""
from __future__ import annotations

import argparse
import copy
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
CFG = HERE / "configs-beta"
OUT = HERE / "isc27-beta.yml"
HOSTS_990 = "agent_hosts_990.txt"

BFC_LINE = re.compile(r"^    beta_full_coverage: \d+(.*)$", re.M)
SNOW_MI = re.compile(r"^(    max_inflight: 64\b.*\n)", re.M)

KEEP = {"e1-hier270-ps-analytic", "e1-hier270-ps-analytic-poisson7"}

ORDER = [
    # RQ3: learning at G=3
    "e1-hier90-snow-linucb-shared", "e1-hier90-snow-linucb-pergroup",
    "e1-hier90-snow-linucb-shared-poisson3", "e1-hier90-snow-linucb-pergroup-poisson3",
    "e2-hier90-snow-linucb-shared", "e2-hier90-snow-linucb-pergroup", "e2-hier90-snow-lints",
    "e2-hier90-snow-eps", "e2-hier90-snow-ucb1", "e2-hier90-snow-random",
    "e2-hier90-snow-linucb-noguard",
    "e1-hier270-snow-linucb-shared", "e1-hier270-snow-linucb-shared-poisson7",
    "e2-hier270-snow-random", "e2-hier270-snow-eps", "e2-hier270-snow-ucb1",
    "e2-hier270-snow-linucb-shared",
    # RQ5: resilience and mixed workloads
    "e5-hier90-snow-gossipoff", "e6-hier30-snow", "e6-hier30-snow-mixed",
    "e7f-hier90-snow-analytic-poisson3", "e7c-hier90-snow-analytic-poisson3",
    "e1-hier90-snow-mixed",
    # RQ1 / RQ2: the 2x2 at G=1
    "e1-hier90-snow-analytic", "e1-hier90-ps-analytic", "e1-hier90-sp-analytic",
    "e1-hier90-snow-analytic-poisson3", "e1-hier90-ps-analytic-poisson3",
    "e1-hier90-sp-analytic-poisson3",
    "e1-hier270-snow-analytic", "e1-hier270-sp-analytic",
    "e1-hier270-snow-analytic-poisson7", "e1-hier270-sp-analytic-poisson7",
    # RQ1: flat mesh (samples everywhere; beta_full_coverage has no effect)
    "e1-mesh90-snow-analytic", "e1-mesh120-snow-analytic", "e1-mesh180-snow-analytic",
    # E3a-c variants
    "e2a-hier90-snow-linucb-d100", "e2a-hier90-snow-linucb-d098", "e2a-hier90-snow-eps-s0",
    "e2a-hier90-snow-eps-s002", "e2b-hier90-snow-linucb-shared", "e2b-hier90-snow-linucb-nodecay",
    "e2b-hier90-snow-eps", "e2c-mixshift-hier90-snow-linucb-shared",
    "e2c-mixshift-hier90-snow-linucb-pergroup", "e2c-mixshift-hier90-snow-eps",
    "e2c-workday-hier90-snow-linucb-shared", "e2c-workday-hier90-snow-linucb-pergroup",
    "e2c-workday-hier90-snow-eps",
    # extra cells (PBFT: retries, equivalence)
    "e2r-hier90-pbft-random", "e2r-hier90-pbft-linucb-shared", "e1-hier90-pbft-linucb-shared-equiv",
    # RQ4 last
    "e8-hier990-pbft-analytic", "e8-hier990-snow-analytic",
    "e8-hier990-pbft-linucb-shared", "e8-hier990-snow-linucb-shared",
]


def runs_snow(path: str) -> bool:
    d = yaml.safe_load((ROOT / path).read_text())
    return str((d.get("consensus") or {}).get("protocol", "pbft")) in ("snow", "hybrid")


def derive(src: str, bfc: int, cache: dict) -> str:
    """CFG/<stem>_bfcN.yml: `src` with consensus.snow.beta_full_coverage N, nothing else."""
    if src in cache:
        return cache[src]
    text = (ROOT / src).read_text()
    if BFC_LINE.search(text):
        new, n = BFC_LINE.subn(lambda m: f"    beta_full_coverage: {bfc}{m.group(1)}", text)
    else:
        new, n = SNOW_MI.subn(lambda m: m.group(1) + f"    beta_full_coverage: {bfc}\n", text)
    if n != 1:
        raise SystemExit(f"{src}: expected one place for beta_full_coverage, found {n}")
    snow = (yaml.safe_load(new).get("consensus") or {}).get("snow") or {}
    if int(snow.get("beta_full_coverage", -1)) != bfc:
        raise SystemExit(f"{src}: beta_full_coverage did not land in consensus.snow")
    name = Path(src).stem.removeprefix("config_") + f"_bfc{bfc}.yml"
    CFG.mkdir(parents=True, exist_ok=True)
    (CFG / name).write_text(f"# Derived from {src} for the ISC'27 beta re-run "
                            f"(campaigns/isc27-rerun/make_beta.py): consensus.snow."
                            f"beta_full_coverage {bfc}. Regenerate; never edit.\n" + new)
    cache[src] = str((CFG / name).relative_to(ROOT))
    return cache[src]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--beta-full-coverage", type=int, required=True)
    ap.add_argument("--write-hosts", action="store_true",
                    help=f"also write {HOSTS_990} from agent_hosts.txt (run on the database node)")
    a = ap.parse_args()
    bfc = a.beta_full_coverage
    if bfc < 1:
        raise SystemExit("--beta-full-coverage must be >= 1")

    specs = [yaml.safe_load((HERE / f).read_text())
             for f in ("isc27-rerun.yml", "isc27-rerun-extra.yml")]
    defaults = specs[0]["defaults"]
    by_name = {c["name"]: c for s in specs for c in s["cells"]}
    missing = [n for n in ORDER if n not in by_name]
    if missing:
        raise SystemExit(f"cells not in the re-run campaigns: {missing}")

    cache: dict = {}
    cells = []
    for n in ORDER:
        assert n not in KEEP
        cell = copy.deepcopy(by_name[n])
        base = cell["args"]["base-config"]
        if runs_snow(base):
            cell["args"]["base-config"] = derive(base, bfc, cache)
        if n.startswith("e8-hier990-"):
            cell["args"].update({"agents-per-host": 8, "agent-hosts-file": HOSTS_990,
                                 "placement": "spread-coordinators"})
        cells.append(cell)

    if a.write_hosts:
        # The 90 hosts every other cell uses, in their order, then the p3 hosts; agent-62 and
        # agent-74 are left out as in agent_hosts.txt.
        hosts = [h.strip() for h in (ROOT / "agent_hosts.txt").read_text().splitlines()
                 if h.strip()]
        extra = [f"agent-{i}" for i in range(91, 131) if f"agent-{i}" not in hosts
                 and i not in (62, 74)]
        h990 = (hosts + extra)[:124]
        if len(h990) != 124:
            raise SystemExit(f"need 124 hosts for Hier-990 at 8 per host, have {len(h990)}")
        (ROOT / HOSTS_990).write_text("\n".join(h990) + "\n")

    spec = {"out": "runs/campaign-isc27-beta", "defaults": defaults,
            "gate": specs[0]["gate"], "cells": cells}
    OUT.write_text("# ISC'27 beta_full_coverage re-run, generated by campaigns/isc27-rerun/make_beta.py"
                   f" --beta-full-coverage {bfc}\n# (see its docstring). Agent code d63383e0+. "
                   "Regenerate; never edit.\n"
                   + yaml.safe_dump(spec, sort_keys=False, width=200))
    print(f"{len(cells)} cells x {defaults['repeats']} repeats, {len(cache)} derived configs "
          f"-> {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
