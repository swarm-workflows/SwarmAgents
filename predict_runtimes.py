#!/usr/bin/env python3
"""Annotate an already converted job directory with predicted runtimes.

    python predict_runtimes.py --jobs-dir converted_jobs/ --url http://127.0.0.1:8010

Asks the PegasusOracle service (docs/RUNTIME_PREDICTION_PLAN.md) for each `job_*.json` and
writes a `runtime_prediction` block into the record. `wall_time` is not changed. This is the
same annotation `pegasus_to_swarm_converter.py --predict-runtime-url` performs, for a corpus
that exists already; without the Pegasus profiles the input volume comes from each job's
`data_in`, so a corpus converted `--data-nodes per-site` under-reports it.

Nothing is written unless the whole call succeeds. Exit 2: refused (`required` not met, or
no job files). Exit 1: `best-effort` and the service failed, so no record was changed.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import sys

from pegasus_to_swarm_converter import add_runtime_prediction_args, reference_slot_from_args
from swarm.prediction.client import RuntimePredictionError, predict_jobs, resolve_mode


def _write_json(path: str, payload) -> None:
    tmp = f"{path}.tmp-{os.getpid()}"
    with open(tmp, "w") as fh:
        json.dump(payload, fh, indent=2)
    os.replace(tmp, path)


def job_files(jobs_dir: str) -> list:
    """`job_<n>.json` in numeric order."""
    found = []
    for path in glob.glob(os.path.join(jobs_dir, "job_*.json")):
        match = re.fullmatch(r"job_(\d+)\.json", os.path.basename(path))
        if match:
            found.append((int(match.group(1)), path))
    return [path for _n, path in sorted(found)]


def annotate(jobs_dir: str, url: str, mode: str = None, slot=None,
             timeout_s: float = 30.0) -> dict:
    """Predict and rewrite every job record in `jobs_dir`; return the summary."""
    paths = job_files(jobs_dir)
    if not paths:
        raise RuntimePredictionError(f"no job_<n>.json files in {jobs_dir!r}")
    jobs = []
    for path in paths:
        with open(path) as fh:
            jobs.append(json.load(fh))
    summary = predict_jobs(jobs, url, mode=mode, slot=slot, timeout_s=timeout_s)
    if summary["error"]:
        return summary
    for path, job in zip(paths, jobs):
        _write_json(path, job)
    summary_path = os.path.join(jobs_dir, "conversion_summary.json")
    if os.path.isfile(summary_path):
        with open(summary_path) as fh:
            conversion = json.load(fh)
        if isinstance(conversion, dict):
            conversion["runtime_prediction"] = summary
            _write_json(summary_path, conversion)
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--jobs-dir", required=True,
                        help="Directory of converted job_<n>.json records.")
    parser.add_argument("--url", required=True,
                        help="Base URL of the prediction service, e.g. http://127.0.0.1:8010.")
    add_runtime_prediction_args(parser)
    args = parser.parse_args()
    try:
        mode = resolve_mode(args.runtime_prediction, args.url)
        if mode == "off":
            print("--runtime-prediction off: nothing to do")
            return 0
        summary = annotate(args.jobs_dir, args.url, mode=mode,
                           slot=reference_slot_from_args(args),
                           timeout_s=args.predict_timeout_s)
    except (RuntimePredictionError, ValueError) as exc:
        print(f"REFUSED: {exc}")
        return 2
    if summary["error"]:
        print(f"FAILED: {summary['error']}; no record was changed")
        return 1
    print(f"Predicted {summary['predicted']} of {summary['jobs']} job runtime(s) "
          f"{summary['status_counts']}")
    if summary["unpredicted"]:
        reasons = {}
        for entry in summary["unpredicted"]:
            reasons[entry["reason"]] = reasons.get(entry["reason"], 0) + 1
        print(f"  {len(summary['unpredicted'])} job(s) without a prediction: {reasons}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
