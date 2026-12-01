"""Client for the PegasusOracle runtime-prediction service, and submit-time job annotation.

The service (github.com/pegasus-isi/Jobs-Runtime-Prediction, `api.py`) predicts a job's
runtime from its transformation name, the execution slot (cores, CPU speed, RAM, hostname)
and its input volume. This module is the only place that knows the service's request and
response shapes and the only place that maps a Swarm job record onto the model's features.

The prediction is written to the job record as `runtime_prediction` and never touches
`wall_time`: in `simulate` mode `wall_time` is how long the job sleeps, so overwriting it
would make the run execute the prediction and hide every prediction error.

Standard library only (`urllib`), so the converter and the agents gain no dependency.
"""

from __future__ import annotations

import json
import math
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional, Tuple

#: `off`: do not call the service. `best-effort`: annotate what can be predicted and report
#: the rest. `required`: refuse unless every job is predicted.
MODES = ("off", "best-effort", "required")

#: Recorded on every prediction so a job record says where its estimate came from.
SOURCE = "pegasus-oracle"

#: The service refuses more than 10,000 jobs per batch; stay well under it.
DEFAULT_BATCH_SIZE = 1000

_KB_PER_GB = 1024.0 * 1024.0


class RuntimePredictionError(Exception):
    """The service could not be reached, answered badly, or `required` was not met."""


@dataclass
class ReferenceSlot:
    """The execution slot a submit-time prediction assumes.

    The model's features include the slot that runs the job, which is not known when the
    job is submitted. `cpu_count` and `ram_gb` left as `None` mean "the job's own request",
    i.e. a slot exactly as large as the job asked for. Swarm records no CPU speed, so that
    is a constant; `hostname` only matters for the five sites the model was trained on.
    """
    hostname: str = "unknown"
    cpu_count: Optional[int] = None
    cpu_speed_mhz: float = 2600.0
    ram_gb: Optional[float] = None

    def __post_init__(self):
        if self.cpu_count is not None and int(self.cpu_count) < 1:
            raise ValueError(f"reference slot cpu_count must be >= 1, got {self.cpu_count!r}")
        if not float(self.cpu_speed_mhz) > 0:
            raise ValueError(
                f"reference slot cpu_speed_mhz must be > 0, got {self.cpu_speed_mhz!r}")
        if self.ram_gb is not None and float(self.ram_gb) < 0:
            raise ValueError(f"reference slot ram_gb must be >= 0, got {self.ram_gb!r}")


def resolve_mode(mode: Optional[str], url: Optional[str]) -> str:
    """Resolve the prediction mode, refusing an unknown value or a mode with no URL.

    No mode given means `best-effort` when a URL is given and `off` otherwise.
    """
    if mode is None:
        mode = "best-effort" if url else "off"
    mode = str(mode).lower()
    if mode not in MODES:
        raise ValueError(
            f"runtime prediction mode {mode!r} is not one of "
            f"{', '.join(repr(m) for m in MODES)}")
    if mode != "off" and not url:
        raise ValueError(f"runtime prediction mode {mode!r} needs the predictor URL")
    return mode


def pegasus_job_name(job: dict) -> str:
    """The Pegasus job name behind a converted job record.

    The converter builds the Swarm id as `<workflow>_<job_name>`. The model falls back on
    the leading token of the job name when it does not know the transformation, so sending
    the Swarm id would make that token the run name.
    """
    job_id = str(job.get("id") or "")
    workflow = str(job.get("workflow") or "")
    if workflow and job_id.startswith(workflow + "_"):
        return job_id[len(workflow) + 1:]
    return job_id


def transformation_of(job: dict) -> str:
    """The job's logical transformation name, or '' when the record carries none."""
    name = job.get("transformation")
    if not name:
        name = (job.get("execution") or {}).get("transformation")
    return str(name or "").strip()


def input_volume(job: dict, profile: Optional[dict] = None) -> Tuple[float, int, int]:
    """(total input bytes, input file count, files of unknown size).

    From the Pegasus profile when one is given: its input list is complete, whereas a job
    converted `--data-nodes per-site` keeps one data node per site. Otherwise from the
    job's `data_in`. A file of unknown size counts as a file and adds no bytes.
    """
    files = (profile or {}).get("input_files_db")
    if files is None:
        files = job.get("data_in") or []
    total = 0.0
    unknown = 0
    for entry in files:
        size = entry.get("size_bytes") if isinstance(entry, dict) else None
        if size is None:
            unknown += 1
        else:
            total += float(size)
    if profile and files and unknown == len(files):
        # The extractor's own total, when it has one and the per-file sizes are all absent.
        recorded = profile.get("total_input_size_bytes_db")
        if recorded:
            total = float(recorded)
    return total, len(files), unknown


def job_inputs(job: dict, profile: Optional[dict] = None) -> Optional[dict]:
    """The slot-independent model inputs of one job, or None when it has no transformation.

    `transformation`, `job_name` (the Pegasus job name; the model falls back on its leading
    token for a transformation it does not know), `input_bytes_total`, `input_files_count`.
    The converter stores this on the record as `prediction_inputs`, so an agent can ask for
    its own slot's prediction without the profile. Order: the profile when one is given (its
    input list is complete), else the stored `prediction_inputs`, else the record itself.
    """
    stored = job.get("prediction_inputs")
    if profile is None and isinstance(stored, dict) and stored.get("transformation"):
        return {
            "transformation": str(stored["transformation"]),
            "job_name": str(stored.get("job_name") or job.get("id") or ""),
            "input_bytes_total": float(stored.get("input_bytes_total") or 0.0),
            "input_files_count": int(stored.get("input_files_count") or 0),
        }
    transformation = transformation_of(job)
    if not transformation:
        return None
    input_bytes, input_files, _unknown = input_volume(job, profile)
    return {
        "transformation": transformation,
        "job_name": pegasus_job_name(job),
        "input_bytes_total": float(input_bytes),
        "input_files_count": int(input_files),
    }


def slot_row(inputs: dict, hostname: str, cpu_count: int, cpu_speed_mhz: float,
             ram_gb: float) -> dict:
    """One request row: a job's inputs on one execution slot, in the model's units
    (RAM in kB, CPU speed in MHz, sizes in bytes)."""
    return {
        "job_id": inputs["job_name"],
        "transformation": inputs["transformation"],
        "hostname": hostname,
        "cpu_count": int(cpu_count),
        "cpu_speed": float(cpu_speed_mhz),
        "ram": round(float(ram_gb) * _KB_PER_GB, 1),
        "input_bytes_total": float(inputs["input_bytes_total"]),
        "input_files_count": int(inputs["input_files_count"]),
    }


def features_for_job(job: dict, slot: ReferenceSlot,
                     profile: Optional[dict] = None) -> Optional[dict]:
    """The request row for one job, or None when it has no transformation name.

    With `job_inputs` and `slot_row`, the single definition of how a Swarm job maps onto
    the model's inputs.
    """
    inputs = job_inputs(job, profile)
    if inputs is None:
        return None
    caps = job.get("capacities") or {}
    cpu_count = slot.cpu_count
    if cpu_count is None:
        cpu_count = max(1, int(math.ceil(float(caps.get("core") or 1))))
    ram_gb = slot.ram_gb
    if ram_gb is None:
        ram_gb = float(caps.get("ram") or 0.0)
    return slot_row(inputs, slot.hostname, cpu_count, slot.cpu_speed_mhz, ram_gb)


class RuntimePredictorClient:
    """Thin REST client for the prediction service's `api.py`."""

    def __init__(self, base_url: str, timeout_s: float = 30.0,
                 batch_size: int = DEFAULT_BATCH_SIZE):
        if not base_url:
            raise ValueError("the predictor URL is empty")
        if "://" not in base_url:
            base_url = "http://" + base_url
        if not base_url.lower().startswith(("http://", "https://")):
            raise ValueError(f"the predictor URL must be http(s), got {base_url!r}")
        if batch_size < 1:
            raise ValueError(f"batch_size must be >= 1, got {batch_size!r}")
        self.base_url = base_url.rstrip("/")
        self.timeout_s = float(timeout_s)
        self.batch_size = int(batch_size)

    def _request(self, path: str, payload: Optional[dict] = None) -> Any:
        url = self.base_url + path
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=data, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as response:
                body = response.read()
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:300]
            raise RuntimePredictionError(
                f"{url} answered HTTP {exc.code}: {detail}") from exc
        except (urllib.error.URLError, OSError) as exc:
            raise RuntimePredictionError(f"{url} is unreachable: {exc}") from exc
        try:
            return json.loads(body)
        except ValueError as exc:
            raise RuntimePredictionError(f"{url} did not answer JSON") from exc

    def health(self) -> dict:
        """`GET /health`. Raises unless the service is up AND has a model loaded."""
        info = self._request("/health")
        if not isinstance(info, dict) or not info.get("model_loaded"):
            raise RuntimePredictionError(
                f"{self.base_url} is up but has no model loaded; mount or upload "
                f"pegasus_oracle_model.pkl")
        return info

    def predict(self, rows: List[dict]) -> List[dict]:
        """`POST /predict/batch` for `rows`, in order. One result per row or it raises."""
        results: List[dict] = []
        for start in range(0, len(rows), self.batch_size):
            chunk = rows[start:start + self.batch_size]
            answer = self._request("/predict/batch", {"jobs": chunk})
            predictions = answer.get("predictions") if isinstance(answer, dict) else None
            if not isinstance(predictions, list) or len(predictions) != len(chunk):
                got = len(predictions) if isinstance(predictions, list) else "none"
                raise RuntimePredictionError(
                    f"{self.base_url}/predict/batch returned {got} prediction(s) for "
                    f"{len(chunk)} job(s)")
            results.extend(predictions)
        return results


def prediction_block(result: dict, features: dict) -> Tuple[Optional[dict], Optional[str]]:
    """(the `runtime_prediction` block, None) or (None, why the answer is unusable)."""
    try:
        predicted = float(result["predicted_runtime_s"])
    except (KeyError, TypeError, ValueError):
        return None, "the service returned no predicted_runtime_s"
    if not math.isfinite(predicted) or predicted < 0:
        return None, f"the service returned an unusable runtime ({predicted!r})"

    def _bound(key: str) -> Optional[float]:
        try:
            value = float(result.get(key))
        except (TypeError, ValueError):
            return None
        return value if math.isfinite(value) else None

    block = {
        "predicted_s": predicted,
        "lower_s": _bound("lower_bound_s"),
        "upper_s": _bound("upper_bound_s"),
        "interval_pct": result.get("interval_pct"),
        "status": str(result.get("status") or "UNKNOWN"),
        "n_train": result.get("n_train"),
        "source": SOURCE,
        # What was sent, so the record states which slot the estimate assumes.
        "features": {k: v for k, v in features.items() if k != "job_id"},
    }
    return block, None


def predict_jobs(jobs: List[dict], url: Optional[str], mode: Optional[str] = None,
                 slot: Optional[ReferenceSlot] = None,
                 profiles: Optional[List[Optional[dict]]] = None,
                 client: Optional[RuntimePredictorClient] = None,
                 timeout_s: float = 30.0) -> dict:
    """Annotate job records in place with `runtime_prediction`; return the summary.

    `profiles`, when given, is parallel to `jobs` (the Pegasus profile each was mapped
    from). Any stale `runtime_prediction` on a job is removed first, so a record never
    keeps an estimate this call did not produce.

    `best-effort` never raises for a service problem: it reports it in the summary and
    leaves the jobs unannotated. `required` raises `RuntimePredictionError` when the
    service is unusable or any job ends up without a prediction.
    """
    mode = resolve_mode(mode, url)
    slot = slot or ReferenceSlot()
    summary: Dict[str, Any] = {
        "mode": mode,
        "url": url if mode != "off" else None,
        "source": SOURCE,
        "reference_slot": asdict(slot),
        "model": None,
        "jobs": len(jobs),
        "predicted": 0,
        "status_counts": {},
        "input_sizes_unknown": 0,
        "unpredicted": [],
        "error": None,
    }
    if mode == "off":
        return summary
    if profiles is not None and len(profiles) != len(jobs):
        raise ValueError(f"{len(profiles)} profile(s) given for {len(jobs)} job(s)")

    for job in jobs:
        job.pop("runtime_prediction", None)

    unpredicted: List[dict] = summary["unpredicted"]
    rows: List[dict] = []
    row_jobs: List[dict] = []
    for index, job in enumerate(jobs):
        profile = profiles[index] if profiles is not None else None
        features = features_for_job(job, slot, profile)
        if features is None:
            unpredicted.append({"job": job.get("id"), "reason": "no transformation name"})
            continue
        if input_volume(job, profile)[2]:
            summary["input_sizes_unknown"] += 1
        rows.append(features)
        row_jobs.append(job)

    results: List[dict] = []
    try:
        client = client or RuntimePredictorClient(url, timeout_s=timeout_s)
        health = client.health()
        summary["model"] = {k: health.get(k) for k in
                            ("model_path", "interval_pct", "sparse_threshold",
                             "known_transformations") if k in health}
        if rows:
            results = client.predict(rows)
    except RuntimePredictionError as exc:
        summary["error"] = str(exc)
        if mode == "required":
            raise
        for job in row_jobs:
            unpredicted.append({"job": job.get("id"), "reason": "service error"})
        return summary

    counts: Dict[str, int] = {}
    for job, features, result in zip(row_jobs, rows, results):
        block, reason = prediction_block(result if isinstance(result, dict) else {}, features)
        if block is None:
            unpredicted.append({"job": job.get("id"), "reason": reason})
            continue
        job["runtime_prediction"] = block
        counts[block["status"]] = counts.get(block["status"], 0) + 1
    summary["predicted"] = sum(counts.values())
    summary["status_counts"] = dict(sorted(counts.items()))

    if mode == "required" and unpredicted:
        for job in jobs:
            job.pop("runtime_prediction", None)
        reasons: Dict[str, int] = {}
        for entry in unpredicted:
            reasons[entry["reason"]] = reasons.get(entry["reason"], 0) + 1
        detail = "; ".join(f"{n} x {r}" for r, n in sorted(reasons.items()))
        raise RuntimePredictionError(
            f"runtime prediction is required and {len(unpredicted)} of {len(jobs)} job(s) "
            f"have none ({detail})")
    return summary
