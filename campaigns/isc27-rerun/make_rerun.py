#!/usr/bin/env python3
"""Generate the ISC'27 re-run campaign (2026-12-05) and its derived configs.

    .venv/bin/python3 campaigns/isc27-rerun/make_rerun.py

Why a re-run: the frozen Snow cells ran consensus.snow.max_inflight 16, and on code without
batched delegation writes (a coordinator 74 ms from the store delegated ~2.2 jobs/s, which
was Snow's ~90 s G=3 tail). Code 83729359 batches the writes and ships max_inflight 64.
The smoke pass (runs/campaign-smoke-83729359) showed PBFT unchanged by the code change
(Hier-90 G=3 burst p95 9.6 s vs frozen 6.5-13.6 s), so every PBFT and baseline cell stands
and only cells that run Snow at any tier are re-run here, plus the new cells:
  * S/P  - Snow leaves, PBFT coordinators (the 2x2 of RQ2; P/S is the old "hybrid");
  * Hier-270 G=3 policy sweep under both engines (RQ3 at a second scale);
  * Hier-990 (RQ4), engine x {G=1 analytic, G=3 LinUCB}.

Every derived config is its source with max_inflight 16 -> 64 and nothing else, except the
S/P Hier-270 arm, which also takes the Hier-270 PBFT tuning (counter_propose false,
fanout 256/8192, as campaigns/config_pbft_hier270.yml) because its coordinator tier is PBFT
with 27 coordinators. Cell names keep the frozen names; the 2x2 arms are named by
leaf/coordinator engine: ps = PBFT leaves / Snow coordinators, sp = Snow leaves / PBFT
coordinators. Outputs are regenerated, never edited.
"""
from __future__ import annotations

import copy
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
CFG = HERE / "configs"
OUT_CAMPAIGN = HERE / "isc27-rerun.yml"
FROZEN = ROOT / "campaigns" / "frozen-0bceb349"

MI_RE = re.compile(r"^(    max_inflight: )16(\s.*)?$", re.M)


def derive(src: str, name: str, extra_note: str = "", edits=()) -> str:
    """Write CFG/name from ROOT/src with max_inflight 16 -> 64 (+ edits); return its repo path."""
    text = (ROOT / src).read_text()
    new, n = MI_RE.subn(lambda m: m.group(1) + "64" + (m.group(2) or ""), text)
    if n != 1:
        raise SystemExit(f"{src}: expected one Snow max_inflight 16, found {n}")
    for pattern, repl in edits:
        new, k = re.subn(pattern, repl, new, flags=re.M)
        if k != 1:
            raise SystemExit(f"{src}: edit {pattern!r} matched {k} times")
    head = (f"# Derived from {src} for the ISC'27 re-run (campaigns/isc27-rerun/make_rerun.py): "
            f"consensus.snow.max_inflight 16 -> 64{extra_note}. Regenerate; never edit.\n")
    CFG.mkdir(parents=True, exist_ok=True)
    (CFG / name).write_text(head + new)
    return str((CFG / name).relative_to(ROOT))


HYBRID_SP = [(r"^(    level0: )pbft(\s)", r"\g<1>snow\g<2>"),
             (r"^(    coordinator: )snow(\s)", r"\g<1>pbft\g<2>")]
PBFT_H270 = [(r"^(  fanout_workers: )64(\s)", r"\g<1>256\g<2>"),
             (r"^(  fanout_queue: )2048(\s)", r"\g<1>8192\g<2>"),
             (r"^(    counter_propose: )true", r"\g<1>false")]


def main() -> None:
    c = {}
    # config_swarm_multi.yml on this branch already ships max_inflight 64 (and batched writes);
    # it differs from the frozen tag's file in exactly those two settings.
    c["snow"] = "config_swarm_multi.yml"
    c["ps"] = derive("campaigns/config_hybrid.yml", "hybrid_ps_mi64.yml",
                     " (P/S: PBFT leaves, Snow coordinators)")
    c["sp"] = derive("campaigns/config_hybrid.yml", "hybrid_sp_mi64.yml",
                     "; hybrid.level0 snow, hybrid.coordinator pbft (S/P)", HYBRID_SP)
    c["sp270"] = derive("campaigns/config_hybrid.yml", "hybrid_sp_h270_mi64.yml",
                        "; hybrid.level0 snow, hybrid.coordinator pbft (S/P); and the Hier-270 PBFT "
                        "tuning of campaigns/config_pbft_hier270.yml: counter_propose false, "
                        "fanout_workers/queue 256/8192", HYBRID_SP + PBFT_H270)
    c["snow_lin_shared"] = derive("campaigns/config_snow_linucb_shared.yml", "snow_linucb_shared_mi64.yml")
    c["snow_lin_pergroup"] = derive("campaigns/config_snow_linucb_pergroup.yml", "snow_linucb_pergroup_mi64.yml")
    for f in sorted((ROOT / "campaigns" / "e2").glob("config_e2_snow_*.yml")):
        c["e2:" + f.stem.replace("config_e2_snow_", "")] = derive(
            str(f.relative_to(ROOT)), f.stem.replace("config_", "") + "_mi64.yml")
    c["e5_gossipoff"] = derive("campaigns/config_e5_snow_gossipoff.yml", "e5_snow_gossipoff_mi64.yml")
    c["e6mixed"] = derive("campaigns/config_e6mixed_snow.yml", "e6mixed_snow_mi64.yml")
    c["mixed"] = derive("campaigns/config_mixed_snow.yml", "mixed_snow_mi64.yml")

    frozen = {}
    for f in sorted(FROZEN.glob("*.yml")) + [ROOT / "campaigns/first-runs-21a2d9bb.yml",
                                              ROOT / "campaigns/t6-mixed-hier90.yml"]:
        d = yaml.safe_load(f.read_text())
        for cell in d["cells"]:
            merged = copy.deepcopy(d.get("defaults", {}))
            merged_args = merged.pop("args", {})
            merged_args.update(cell.get("args", {}))
            merged.update({k: v for k, v in cell.items() if k != "args"})
            merged["args"] = merged_args
            frozen[cell["name"]] = merged

    def from_frozen(name, base_config, new_name=None):
        cell = copy.deepcopy(frozen[name])
        for k in ("runner", "repeats", "retries"):
            cell.pop(k, None)
        cell["name"] = new_name or name
        cell["args"]["base-config"] = base_config
        return cell

    def swap_e2(base):  # campaigns/e2/config_e2_snow_X.yml -> derived
        key = "e2:" + Path(base).stem.replace("config_e2_snow_", "")
        return c[key]

    cells = []
    # ---- 1. RQ1 / RQ2: the 2x2 at G=1 (SWARM+ topology), Hier-90 and Hier-270, burst + Poisson
    for fleet, pois in (("hier90", "poisson3"), ("hier270", "poisson7")):
        for suffix in ("", "-" + pois):
            cells.append(from_frozen(f"e1-{fleet}-snow-analytic{suffix}", c["snow"]))
            cells.append(from_frozen(f"e1-{fleet}-hybrid-analytic{suffix}", c["ps"],
                                     f"e1-{fleet}-ps-analytic{suffix}"))
            cells.append(from_frozen(f"e1-{fleet}-hybrid-analytic{suffix}",
                                     c["sp270"] if fleet == "hier270" else c["sp"],
                                     f"e1-{fleet}-sp-analytic{suffix}"))
    # ---- 2. RQ4: Hier-990, 11 agents per host, engine x {G=1 analytic, G=3 LinUCB}
    h990 = {"topology": "hierarchical", "agents": 990, "agents-per-host": 11,
            "master-fleet-size": 990, "jobs": 8000, "pegasus-jobs-dir": "/root/workloads/jobs_8000",
            "runtime": 5400}
    for name, extra in (
            ("e8-hier990-pbft-analytic", {"groups-per-coordinator": 1,
                                          "base-config": "campaigns/config_pbft_hier270.yml"}),
            ("e8-hier990-snow-analytic", {"groups-per-coordinator": 1, "base-config": c["snow"]}),
            ("e8-hier990-pbft-linucb-shared", {"groups-per-coordinator": 3, "delegation-policy": "bandit",
                                               "base-config": "campaigns/config_pbft_linucb_shared.yml"}),
            ("e8-hier990-snow-linucb-shared", {"groups-per-coordinator": 3, "delegation-policy": "bandit",
                                               "base-config": c["snow_lin_shared"]})):
        cells.append({"name": name, "timeout_s": 10800, "args": {**h990, **extra}})
    # ---- 3. RQ3: learning at G=3
    for suffix in ("", "-poisson3"):
        cells.append(from_frozen(f"e1-hier90-snow-linucb-shared{suffix}", c["snow_lin_shared"]))
        cells.append(from_frozen(f"e1-hier90-snow-linucb-pergroup{suffix}", c["snow_lin_pergroup"]))
    for pol in ("linucb-shared", "linucb-pergroup", "lints", "eps", "ucb1", "random", "linucb-noguard"):
        n = f"e2-hier90-snow-{pol}"
        cells.append(from_frozen(n, swap_e2(frozen[n]["args"]["base-config"])))
    for suffix in ("", "-poisson7"):
        cells.append(from_frozen(f"e1-hier270-snow-linucb-shared{suffix}", c["snow_lin_shared"]))
    h270 = {"topology": "hierarchical", "agents": 270, "agents-per-host": 3, "jobs": 5400,
            "pegasus-jobs-dir": "/root/workloads/jobs_5400", "runtime": 5400,
            "groups-per-coordinator": 3, "delegation-policy": "bandit",
            "arrival": "poisson", "arrival-rate": 7.0}
    for pol in ("random", "eps", "ucb1", "linucb-shared"):
        cells.append({"name": f"e2-hier270-pbft-{pol}", "timeout_s": 10800,
                      "args": {**h270, "base-config": f"campaigns/e2/config_e2_pbft_{pol}.yml"}})
        cells.append({"name": f"e2-hier270-snow-{pol}", "timeout_s": 10800,
                      "args": {**h270, "base-config": c["e2:" + pol]}})
    # ---- 4. RQ1: flat mesh
    for n in ("e1-mesh90-snow-analytic", "e1-mesh120-snow-analytic", "e1-mesh180-snow-analytic"):
        cells.append(from_frozen(n, c["snow"]))
    # ---- 5. RQ5: resilience and mixed workloads (Snow arms)
    cells.append(from_frozen("e5-hier90-snow-gossipoff", c["e5_gossipoff"]))
    cells.append(from_frozen("e6-hier30-snow", c["snow"]))
    cells.append(from_frozen("e6-hier30-snow-mixed", c["e6mixed"]))
    cells.append(from_frozen("e7f-hier90-snow-analytic-poisson3", c["snow"]))
    cells.append(from_frozen("e7c-hier90-snow-analytic-poisson3", c["snow"]))
    cells.append(from_frozen("e1-hier90-snow-mixed", c["mixed"]))
    # ---- 6. E3a-c variants (Snow arms): profile flip, rejoin after outage, work-day, mix shift
    for n in ("e2a-hier90-snow-linucb-d100", "e2a-hier90-snow-linucb-d098", "e2a-hier90-snow-eps-s0",
              "e2a-hier90-snow-eps-s002", "e2b-hier90-snow-linucb-shared", "e2b-hier90-snow-linucb-nodecay",
              "e2b-hier90-snow-eps", "e2c-mixshift-hier90-snow-linucb-shared",
              "e2c-mixshift-hier90-snow-linucb-pergroup", "e2c-mixshift-hier90-snow-eps",
              "e2c-workday-hier90-snow-linucb-shared", "e2c-workday-hier90-snow-linucb-pergroup",
              "e2c-workday-hier90-snow-eps"):
        cells.append(from_frozen(n, swap_e2(frozen[n]["args"]["base-config"])))

    write_extra(c)

    names = [x["name"] for x in cells]
    assert len(names) == len(set(names)), "duplicate cell names"
    spec = {
        "out": "runs/campaign-isc27-rerun",
        "defaults": {
            "runner": "run_test.py", "repeats": 3, "retries": 1, "timeout_s": 7200,
            "args": {"mode": "remote", "agent-type": "resource", "db-host": "database",
                     "agent-hosts-file": "agent_hosts.txt", "master-fleet-size": 270, "seed": 42,
                     "rtt-samples": 20, "all-dtns": True,
                     "hierarchical-level1-agent-type": "resource", "inflight-drain-max-s": 1800},
        },
        "gate": {"redis": {"host": "database", "port": 6379},
                 "clock_check": "./fix_slice_clocks.sh --check", "retries": 3, "wait_s": 300},
        "cells": cells,
    }
    header = ("# ISC'27 re-run campaign, generated by campaigns/isc27-rerun/make_rerun.py (see its\n"
              "# docstring). Agent code 83729359+ (branch delegation-fanout). Regenerate; never edit.\n"
              "#   tmux new -d -s rerun 'python3.11 campaign.py campaigns/isc27-rerun/isc27-rerun.yml "
              "--python python3.11 2>&1 | tee -a /root/campaign-isc27-rerun.out'\n")
    OUT_CAMPAIGN.write_text(header + yaml.safe_dump(spec, sort_keys=False, width=200))
    print(f"{len(cells)} cells x 3 repeats -> {OUT_CAMPAIGN.relative_to(ROOT)}")


RUNTIME_RE = re.compile(r"^runtime:\n", re.M)


def write_extra(c) -> None:
    """Cells added on 2026-12-05 after the main re-run started, run as their own campaign on
    the next revision (runtime.job_retries; agent code otherwise unchanged):
      * e2r: Hier-90 G=3 Poisson 3, PBFT, random against LinUCB, with failed jobs retried up
        to 3 times at the executing agent -- does better delegation save time when a failure
        costs a re-run? (Without retries an injected failure costs nothing but the job.)
      * equiv: the frozen e1-hier90-pbft-linucb-shared burst cell, 3 runs, to check that the
        delegation write path leaves PBFT unchanged (the smoke check was one run).
    """
    extra_cfg = {}
    for pol in ("random", "linucb-shared"):
        src = f"campaigns/e2/config_e2_pbft_{pol}.yml"
        text = (ROOT / src).read_text()
        new, n = RUNTIME_RE.subn("runtime:\n  job_retries: 3\n", text)
        if n != 1:
            raise SystemExit(f"{src}: expected one top-level runtime: block, found {n}")
        name = f"e2_pbft_{pol}_retry3.yml"
        (CFG / name).write_text(f"# Derived from {src} for the ISC'27 re-run (make_rerun.py): "
                                f"runtime.job_retries 3. Regenerate; never edit.\n" + new)
        extra_cfg[pol] = str((CFG / name).relative_to(ROOT))
    e2 = {"topology": "hierarchical", "agents": 90, "agents-per-host": 1, "jobs": 1800,
          "pegasus-jobs-dir": "/root/workloads/jobs_1800", "runtime": 3600,
          "groups-per-coordinator": 3, "delegation-policy": "bandit",
          "arrival": "poisson", "arrival-rate": 3.0}
    cells = [{"name": f"e2r-hier90-pbft-{pol}", "timeout_s": 7200,
              "args": {**e2, "base-config": extra_cfg[pol]}} for pol in ("random", "linucb-shared")]
    cells.append({"name": "e1-hier90-pbft-linucb-shared-equiv", "timeout_s": 7200,
                  "args": {"topology": "hierarchical", "agents": 90, "agents-per-host": 1,
                           "jobs": 1800, "pegasus-jobs-dir": "/root/workloads/jobs_1800",
                           "runtime": 3600, "groups-per-coordinator": 3,
                           "delegation-policy": "bandit",
                           "base-config": "campaigns/config_pbft_linucb_shared.yml"}})
    spec = {
        "out": "runs/campaign-isc27-rerun-extra",
        "defaults": {
            "runner": "run_test.py", "repeats": 3, "retries": 1, "timeout_s": 7200,
            "args": {"mode": "remote", "agent-type": "resource", "db-host": "database",
                     "agent-hosts-file": "agent_hosts.txt", "master-fleet-size": 270, "seed": 42,
                     "rtt-samples": 20, "all-dtns": True,
                     "hierarchical-level1-agent-type": "resource", "inflight-drain-max-s": 1800},
        },
        "gate": {"redis": {"host": "database", "port": 6379},
                 "clock_check": "./fix_slice_clocks.sh --check", "retries": 3, "wait_s": 300},
        "cells": cells,
    }
    out = HERE / "isc27-rerun-extra.yml"
    out.write_text("# ISC'27 re-run, extra cells (retries, PBFT equivalence), generated by make_rerun.py.\n"
                   "# Runs after isc27-rerun.yml on the next revision. Regenerate; never edit.\n"
                   + yaml.safe_dump(spec, sort_keys=False, width=200))
    print(f"{len(cells)} extra cells x 3 repeats -> {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
