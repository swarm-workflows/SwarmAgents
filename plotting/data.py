"""Shared data loading and saving helpers used across plotting modules."""

import csv
import json
import os
import sys
from typing import Any

import pandas as pd
import redis

from swarm.database.repository import Repository
from swarm.models.job import Job, ObjectState


# ---------------------------------------------------------------------------
# Run identity
#
# Agents write `metrics:<id>` to Redis at teardown, and an agent that outlives its run writes
# whenever it is finally killed — which can be after the next run has flushed Redis. Those
# leftovers are keyed by agent id, so they do not collide loudly; they just show up as that
# agent's numbers. smoke-g2-llm's metrics.json was 15/16 leftovers from smoke-g2-bandit.
#
# The expected run id is process-global rather than a parameter because the loaders are called
# from ~10 places in the plotting package, and a filter that one call site forgets to pass is
# worse than no filter: it reports contaminated numbers on some plots and clean ones on others.
# ---------------------------------------------------------------------------
_EXPECTED_RUN_ID: str | None = None


def set_expected_run_id(run_id: str | None) -> None:
    """Restrict every subsequent Redis metrics load to payloads stamped with `run_id`."""
    global _EXPECTED_RUN_ID
    _EXPECTED_RUN_ID = run_id or None


def expected_run_id() -> str | None:
    return _EXPECTED_RUN_ID


def _filter_by_run_id(metrics_by_agent: dict[int, dict]) -> dict[int, dict]:
    """Drop payloads that belong to another run, reporting each one dropped."""
    if not _EXPECTED_RUN_ID:
        return metrics_by_agent
    kept, dropped = {}, []
    for agent_id, entry in metrics_by_agent.items():
        if entry.get("run_id") == _EXPECTED_RUN_ID:
            kept[agent_id] = entry
        else:
            dropped.append((agent_id, entry.get("run_id"), entry.get("saved_at")))
    if dropped:
        print(f"WARNING: dropped {len(dropped)} metrics payload(s) from another run "
              f"(expected run_id={_EXPECTED_RUN_ID}):", file=sys.stderr)
        for agent_id, run_id, saved_at in sorted(dropped):
            stamp = ""
            if saved_at:
                from datetime import datetime as _dt
                stamp = f", saved_at={_dt.fromtimestamp(saved_at):%Y-%m-%d %H:%M:%S}"
            print(f"  agent {agent_id}: run_id={run_id!r}{stamp}", file=sys.stderr)
    return kept


def load_metrics_from_repo(repo: Repository) -> dict[int, dict]:
    """
    Load metrics objects from Redis and normalize their shape.
    Expected schema per agent:
      {
        "id": <int>,
        "restarts": {job_id: count, ...} or {},
        "conflicts": {job_id: count, ...} or {},
        "idle_time": [floats] or [],
        "load_trace": [[timestamp, load], ...] or []
      }
    Returns: {agent_id: metrics_dict}
    """
    metrics_by_agent: dict[int, dict] = {}
    try:
        raw = repo.get_all_objects(key_prefix="metrics", level=None)
    except Exception:
        raw = []

    if not raw:
        return {}

    for entry in raw:
        # entry can be dict or a serialized json string
        if isinstance(entry, str):
            try:
                entry = json.loads(entry)
            except Exception:
                continue
        if not isinstance(entry, dict):
            continue
        agent_id = entry.get("id")
        if agent_id is None:
            # Some repos return keys; try to sniff common patterns
            # e.g., {"key":"metrics:1","value":{"id":1,...}}
            if "value" in entry and isinstance(entry["value"], dict):
                agent_id = entry["value"].get("id")
                entry = entry["value"]
        if agent_id is None:
            continue

        # normalize fields
        entry.setdefault("restarts", {})
        entry.setdefault("conflicts", {})
        entry.setdefault("idle_time", [])
        entry.setdefault("load_trace", [])
        metrics_by_agent[int(agent_id)] = entry

    return _filter_by_run_id(metrics_by_agent)


def load_metrics_from_file(path: str) -> dict[int, dict]:
    """
    Load metrics from a saved JSON file.
    Returns: {agent_id: metrics_dict}
    """
    if not os.path.exists(path):
        return {}

    try:
        with open(path, 'r') as f:
            metrics = json.load(f)

        # Convert string keys to int keys if needed
        return {int(k): v for k, v in metrics.items()}
    except Exception as e:
        print(f"Error loading metrics from {path}: {e}")
        return {}


def load_jobs_csv(csv_path: str, dedup: bool = True) -> pd.DataFrame:
    """Load an all_jobs.csv file: numeric columns, ONE row per job.

    On a hierarchical run the export holds one record per tier, and the coordinator's copy
    has coordinator-tier stamps only — so read raw, its shorter `scheduling_latency` entered
    the SWARM latency CDF beside the leaf's, `jobs_total` doubled, and coordinators counted as
    leaders: SWARM biased fast against the baselines (code review 2026-10-05 §42). Dedup uses
    the collector's own rule, so the figure and the table pick the same record.
    """
    df = pd.read_csv(csv_path)
    for col in ["submitted_at", "selection_started_at", "assigned_at",
                 "started_at", "completed_at", "scheduling_latency", "reasoning_time",
                 "selection_total"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    if dedup:
        from evaluation.collect import dedup_jobs
        df = dedup_jobs(df).reset_index(drop=True)
    return df


def load_jobs_from_csv(output_dir: str) -> pd.DataFrame:
    """Load job data from a run directory: `all_jobs.csv`, which is what run_test.py writes
    (deduplicated to one row per job), else a legacy `jobs.csv`. It read only `jobs.csv`, which
    a current run does not produce (code review 2026-10-05 §46)."""
    all_jobs = os.path.join(output_dir, "all_jobs.csv")
    if os.path.exists(all_jobs):
        return load_jobs_csv(all_jobs)
    jobs_path = os.path.join(output_dir, "jobs.csv")
    if os.path.exists(jobs_path):
        return pd.read_csv(jobs_path)
    return pd.DataFrame()


def load_jobs_from_redis(db_host: str, db_port: int = 6379) -> pd.DataFrame:
    """Load job data from Redis."""
    if Repository is None:
        return pd.DataFrame()

    redis_client = redis.StrictRedis(
        host=db_host,
        port=db_port,
        decode_responses=True
    )
    repo = Repository(redis_client=redis_client)
    jobs = []

    try:
        # EVERY job key, whatever its level and group. This walked groups 0-9 only, and Hier-270
        # has 27 level-0 groups, so most of its jobs were silently dropped (§46).
        keys = list(redis_client.scan_iter(match=f"{Repository.KEY_JOB}:*", count=1000))
        for i in range(0, len(keys), 500):
            for raw in redis_client.mget(keys[i:i + 500]):
                try:
                    data = json.loads(raw) if raw else None
                except (TypeError, ValueError):
                    continue
                if isinstance(data, dict):
                    jobs.append(data)
    except Exception as e:
        print(f"Warning: Error loading jobs from Redis: {e}")

    if jobs:
        return pd.DataFrame(jobs)
    return pd.DataFrame()


def load_metrics_from_redis(db_host: str, db_port: int = 6379) -> dict[int, dict]:
    """Load metrics from Redis."""
    if Repository is None:
        print("Error: swarm package not available. Use --from-csv mode.")
        sys.exit(1)

    redis_client = redis.StrictRedis(
        host=db_host,
        port=db_port,
        decode_responses=True
    )
    repo = Repository(redis_client=redis_client)
    metrics_by_agent = {}

    try:
        raw = repo.get_all_objects(key_prefix="metrics", level=None)
        for data in raw:
            if isinstance(data, dict) and "id" in data:
                agent_id = int(data["id"])
                metrics_by_agent[agent_id] = data
    except Exception as e:
        print(f"Error loading from Redis: {e}")

    return _filter_by_run_id(metrics_by_agent)


def save_metrics(metrics: dict[int, dict], path: str):
    """Save metrics dict to JSON file."""
    with open(path, 'w', newline='') as f:
        json.dump(metrics, f, indent=2)


def save_agents(agents: list[Any], path: str):
    """Save agents list to JSON file."""
    with open(path, 'w', newline='') as f:
        json.dump(agents, f, indent=2)


#: Appended to every jobs CSV (2026-12-01): the trace runtime and the two predictions a job
#: can carry, so `evaluation/collect.py` can score them. Blank where the job has none.
PREDICTION_COLUMNS = [
    'wall_time',
    'predicted_s', 'predicted_lower_s', 'predicted_upper_s', 'prediction_status',
    'slot_predicted_s', 'slot_lower_s', 'slot_upper_s', 'slot_prediction_status',
]


def _prediction_cells(job) -> list:
    def cells(block):
        if not isinstance(block, dict) or block.get("predicted_s") is None:
            return ["", "", "", ""]
        return [block.get("predicted_s"),
                "" if block.get("lower_s") is None else block.get("lower_s"),
                "" if block.get("upper_s") is None else block.get("upper_s"),
                block.get("status") or ""]
    wall_time = getattr(job, "wall_time", None)
    return (["" if wall_time is None else wall_time]
            + cells(getattr(job, "runtime_prediction", None))
            + cells(getattr(job, "slot_prediction", None)))


def save_jobs(jobs: list[Any], path: str, level: int | None = None):
    """
    Save jobs to CSV with level-specific timestamps.

    Args:
        jobs: List of job objects or dicts
        path: Output CSV path
        level: Hierarchy level (0, 1, etc.). If None, uses last timestamp (backward compatible)
    """
    detailed_latency = []
    pending_jobs = []
    for job_data in jobs:
        # The group the record's Redis key named, when the caller fetched it with
        # `Repository.get_all_objects_with_group`; blank otherwise (T-5).
        key_group = job_data.get("_key_group", "") if isinstance(job_data, dict) else ""
        if isinstance(job_data, dict):
            job = Job()
            job.from_dict(job_data)
        else:
            job = job_data

        job_id = job.job_id
        leader_id = getattr(job, "leader_id", None)

        # Ensure numeric/float for reasoning_time (0.0 if missing)
        reasoning_time = getattr(job, "reasoning_time", None)
        try:
            reasoning_time = float(reasoning_time) if reasoning_time is not None else 0.0
        except Exception:
            reasoning_time = 0.0

        # Extract timestamps for the specified level
        submitted_at_dict = job.submitted_at_dict
        selection_started_at_dict = job.selection_started_at_dict
        assigned_at_dict = job.assigned_at_dict
        started_at_dict = job.started_at_dict
        completed_at_dict = job.completed_at_dict

        # Choose timestamp based on level
        if level is not None:
            # Use timestamps at the specified level (if available)
            submitted_at = submitted_at_dict.get(level, submitted_at_dict.get(0, 0))
            selection_started_at = selection_started_at_dict.get(level, 0)
            assigned_at = assigned_at_dict.get(level, 0)
            started_at = started_at_dict.get(level, started_at_dict.get(0, 0))
            completed_at = completed_at_dict.get(level, completed_at_dict.get(0, 0))
        else:
            # The combined export. Timestamps are per LEVEL on a hierarchical job, and which
            # level each column takes from decides what the derived metrics mean:
            #
            # * `submitted_at` is the EARLIEST stamp — the job's arrival at the top tier. It
            #   used to be the level-0 stamp, which on a hierarchical run is set at DELEGATION
            #   (`scheduling_main` moves the job to level-1 and calls `mark_submitted`), so
            #   scheduling latency, job latency, makespan and throughput all silently excluded
            #   the coordinator tier — the tier where PBFT collapses. On a flat run there is
            #   only level 0 and nothing changes.
            # * `selection_started_at`/`assigned_at` stay the LAST stamps: the leaf tier's
            #   consensus, which is what `selection_*` has always reported (per-tier numbers
            #   are in level<N>_jobs.csv). `selection_total` below is the sum over tiers.
            # * `started_at`/`completed_at` are the last stamps: execution happens at a leaf.
            submitted_at = min(submitted_at_dict.values()) if submitted_at_dict else 0
            selection_started_at = max(selection_started_at_dict.values()) if selection_started_at_dict else 0
            assigned_at = max(assigned_at_dict.values()) if assigned_at_dict else 0
            started_at = max(started_at_dict.values()) if started_at_dict else 0
            completed_at = max(completed_at_dict.values()) if completed_at_dict else 0

        # Consensus time summed over every tier the job passed through: each level's own
        # (assigned - selection_started), for levels that have both stamps. On a flat run this
        # equals the leaf-tier selection time; on a hierarchical run it is the end-to-end
        # consensus cost the leaf-tier `selection_*` column leaves out.
        selection_total = 0.0
        for lvl, started in selection_started_at_dict.items():
            done = assigned_at_dict.get(lvl)
            if started and done and done >= started:
                selection_total += done - started

        # Calculate scheduling latency for this level
        scheduling_latency = assigned_at - submitted_at if assigned_at and submitted_at else 0

        prediction_cells = _prediction_cells(job)

        # IMPORTANT: leader_id before reasoning_time to match header
        if leader_id is None or job.state not in [ObjectState.READY, ObjectState.RUNNING, ObjectState.COMPLETE]:
            pending_jobs.append([
            job_id,
            submitted_at,
            selection_started_at,
            assigned_at,
            started_at,
            completed_at,
            job.exit_status if job.exit_status is not None else 0,
            leader_id,
            reasoning_time,
            scheduling_latency,
            selection_total,
            key_group,
            1 if getattr(job, "refusal_reason", None) else 0,
            ] + prediction_cells)
        else:
            detailed_latency.append([
                job_id,
                submitted_at,
                selection_started_at,
                assigned_at,
                started_at,
                completed_at,
                job.exit_status if job.exit_status is not None else 0,
                leader_id,
                reasoning_time,
                scheduling_latency,
                selection_total,
                key_group,
                1 if getattr(job, "refusal_reason", None) else 0,
            ] + prediction_cells)

    file_name = f"{path}/all_jobs.csv" if level is None else f"{path}/level{level}_jobs.csv"
    pending_file_name = f"{path}/pending_jobs.csv" if level is None else f"{path}/pending_level{level}_jobs.csv"
    with open(file_name, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow([
            'job_id', 'submitted_at', 'selection_started_at', 'assigned_at',
            'started_at', 'completed_at', 'exit_status', 'leader_id', 'reasoning_time', 'scheduling_latency',
            'selection_total', 'group', 'refused',
        ] + PREDICTION_COLUMNS)
        writer.writerows(detailed_latency)

    with open(pending_file_name, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow([
            'job_id', 'submitted_at', 'selection_started_at', 'assigned_at',
            'started_at', 'completed_at', 'exit_status', 'leader_id', 'reasoning_time', 'scheduling_latency',
            'selection_total', 'group', 'refused',
        ] + PREDICTION_COLUMNS)
        writer.writerows(pending_jobs)
