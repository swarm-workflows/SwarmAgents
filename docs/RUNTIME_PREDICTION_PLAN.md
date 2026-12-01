# Runtime prediction integration plan

Integrating the Pegasus runtime predictor (PegasusOracle) into SwarmAgents: a prediction
service runs in its own container, Swarm calls its REST API, and the predicted runtime is
carried on each job and optionally used when pricing it.

- Service code: <https://github.com/pegasus-isi/Jobs-Runtime-Prediction>
- Model: <https://github.com/pegasus-isi/pegasus/tree/main/packages/pegasus-runtime/src/Pegasus/runtime/models>

Status (2026-12-01): Phases 1 and 2 implemented (submit-time) and smoke-tested against the
real `api.py` serving the Pegasus `pegasus_oracle_model.pkl` (§6). Phase 0's parity check,
and Phases 3 and 4, are open.

## 1. What the service offers

| Item | Value |
|------|-------|
| Container | `api.py` only (FastAPI, port 8000). The integration API and Streamlit UI are not needed |
| Endpoints | `GET /health`, `POST /predict`, `POST /predict/batch` (up to 10,000 jobs) |
| Inputs per job | `job_id`, `transformation`, `hostname`, `cpu_count`, `cpu_speed` (MHz), `ram` (kB), `input_bytes_total`, `input_files_count` |
| Outputs per job | `predicted_runtime_s`, `lower_bound_s`, `upper_bound_s`, `interval_pct`, `status`, `n_train` |
| Status values | `NORMAL`, `SPARSE` (few training samples), `ZERO_SHOT` (transformation never seen), `RULE_BASED` (fixed rule) |
| Model file | `pegasus_oracle_model.pkl`, which the Pegasus models directory ships beside the ONNX export |

## 2. Facts that shape the design

1. **The prediction depends on the host.** CPU count, CPU speed and RAM of the execution
   slot are model features, so one job has a different prediction on each agent flavor. A
   submit-time prediction therefore needs a *reference slot*.
2. **`wall_time` is the simulated sleep.** In `simulate` mode a job sleeps for its trace
   `wall_time`. Overwriting it with a prediction would make the simulation run the
   prediction and hide every prediction error. The prediction is a separate field.
3. **The container and Pegasus's embedded predictor have diverged.** `predictor.py` in the
   Pegasus package has a wider site mapping and a transformation-name resolver that `api.py`
   lacks, so the same model may give different numbers through the two paths. Not yet
   compared (Phase 0).
4. **`hostname` carries no signal on FABRIC.** The model encodes five known sites; every
   other host, including every FABRIC agent, falls in the "other" bucket.
5. **`/model/upload` unpickles any uploaded file with no authentication.** The service
   must be reachable only from the internal network.
6. **Input sizes in a replay are trace values.** A converted job's intermediate input sizes
   come from the recorded run. At a true submission those files do not exist yet, so the
   replayed features are more complete than a live submission's would be.

## 3. Decisions taken

- **Where the call happens:** submit-time (in the converter) with a reference slot.
  Per-agent prediction is Phase 3.
- **Workloads:** converted Pegasus workflows only. Synthetic `job_generator.py` jobs have
  no transformation name and would all be `ZERO_SHOT`.
- **Use in scheduling:** the estimate replaces `wall_time` wherever a decision reads it (the
  time penalty, the cost's per-type weights, the bandit context's runtime feature). The
  utilization backlog is not time-weighted and is left unchanged.

## 4. Phases

### Phase 0: service and parity check

- [x] `runtime-predictor` service in `docker-compose.yml`, model mounted read-only,
  published on `127.0.0.1:8010` only.
- [ ] Run a handful of jobs through both the container and `Pegasus.runtime.predictor` and
  compare. If they differ, pick the reference before quoting any number. One difference is
  already confirmed (§6): the container matches transformation names exactly.

### Phase 1: client and submit-time enrichment (done)

- `swarm/prediction/client.py`: the REST client (stdlib `urllib`, batched), the feature
  builder, and `predict_jobs()`, which annotates job records in place.
- Feature mapping, defined once in `features_for_job()`:

  | Model input | Source in Swarm |
  |-------------|-----------------|
  | `transformation` | top-level `transformation` on the job record, else `execution.transformation` |
  | `job_id` | the Pegasus job name (`id` minus the `workflow` prefix); the model's fallback splits it on `_`/`-` |
  | `cpu_count` | reference slot cores, else the job's requested cores |
  | `ram` (kB) | reference slot RAM, else the job's requested RAM (GB × 1024²) |
  | `cpu_speed` (MHz) | reference slot, default 2600 (Swarm records no CPU speed) |
  | `hostname` | reference slot, default `unknown` |
  | `input_bytes_total`, `input_files_count` | the profile's input file list when converting, else the job's `data_in` |

- `Job.runtime_prediction`: `predicted_s`, `lower_s`, `upper_s`, `interval_pct`, `status`,
  `n_train`, `source` and the `features` sent. Round-trips through `to_dict`/`from_dict`.
- The converter writes a top-level `transformation` on every job record and takes
  `--predict-runtime-url`, `--runtime-prediction off|best-effort|required` and the
  `--predict-slot-*` reference-slot flags. `required` refuses the conversion when the
  service is unreachable, has no model loaded, or leaves any job unpredicted.
- `conversion_summary.json` gains a `runtime_prediction` section: mode, URL, reference
  slot, model info, counts by status, and each unpredicted job with its reason.
- `predict_runtimes.py --jobs-dir <dir>` annotates an already converted corpus in place.
- `run_test.py --pegasus-predict-runtime-url/--pegasus-runtime-prediction` pass through to
  the conversion it runs.

### Phase 2: use the estimate in scheduling (done)

- `Job.estimated_wall_time()` is the single definition of the runtime a decision sees.
- `job_selection.runtime_estimate: trace|predicted`, default `trace`; unknown values raise.
  Under `predicted`, a job with no prediction falls back to its trace `wall_time`; the
  conversion summary's `unpredicted` list is the validity column for that.
- Read through the accessor: the cost time penalty and its cache signature
  (`resource_agent.py`), the bandit context's runtime feature (`swarm/rl/context.py`) and the
  centralized baselines' cost.
- `Job.job_type` stays classified from the trace `wall_time` under both settings. The
  failure simulation, the injected failure profile and the per-type failure statistics are
  keyed by it, so a label that moved with the estimate would change which jobs fail (found
  by the stop-time review). The cost's per-type weight tuning reads
  `Job.decision_job_type()`, which classifies from the estimate and is never stored. The
  bandit's job-type one-hot and failure-rate lookup keep the trace label.
- The simulated sleep still reads the trace `wall_time`.
- Each agent's metrics payload reports `runtime_estimate`; `evaluation/collect.py` exports
  it as a column (`mixed` when agents disagree).

### Phase 3: per-agent prediction (open, optional)

Each agent asks for its own slot's prediction, which is the only way to use the model's
host features. It must be prefetched off the inbound and consensus threads and cached per
transformation and input-size bucket, and it adds a network dependency to selection.

### Phase 4: measurement (open)

- Per-job prediction error against the trace `wall_time` (simulate) or the measured runtime
  (real execution), as collector columns, split by prediction status.
- A campaign arm comparing `runtime_estimate: trace` and `predicted`.
- Time-weighting the utilization backlog by the estimate, if the arm shows the time penalty
  alone moves nothing.

## 5. Running it

```bash
# 1. Model: copy pegasus_oracle_model.pkl from the Pegasus models directory into ./predictor-models/
# 2. Service (builds from the Jobs-Runtime-Prediction repository)
docker compose up -d runtime-predictor
curl -s http://127.0.0.1:8010/health

# 3a. Convert with predictions
python pegasus_to_swarm_converter.py --input all_runs_jobs_profile.json --input-type json \
    --output-dir converted_jobs/ --dag-gating --dtn-names dtn1,dtn2 \
    --predict-runtime-url http://127.0.0.1:8010 --runtime-prediction required

# 3b. Or annotate an existing converted corpus
python predict_runtimes.py --jobs-dir converted_jobs/ --url http://127.0.0.1:8010

# 4. Price jobs with the prediction: in the base config
#    job_selection:
#      runtime_estimate: predicted
```

Tests: `tests/test_runtime_prediction.py`.

## 6. Smoke test against the real service (2026-12-01)

`api.py` was run locally (not in Docker) with the Pegasus `pegasus_oracle_model.pkl`; it
loaded and reported 203 known transformations. Five hand-made profiles, each requesting
1 core and 2 GB, were converted with `--runtime-prediction required`:

| Transformation sent | Predicted (s) | 90 % interval (s) | Status | `n_train` |
|---------------------|---------------|-------------------|--------|-----------|
| `level1` | 100.5 | 71.9 to 206.0 | NORMAL | 5599 |
| `inspiral-FULL_DATA-L1_ID4` | 264.5 | 181.2 to 506.9 | NORMAL | 2458 |
| `analyze_moisture` | 87.0 | 62.5 to 306.7 | ZERO_SHOT | 0 |
| `pegasus::transfer` | 124.7 | 86.4 to 234.3 | ZERO_SHOT | 0 |
| `namespace::level1:1.0` | 96.8 | 67.2 to 205.7 | ZERO_SHOT | 0 |

What this shows:

- **The container matches names exactly.** `namespace::level1:1.0` is `ZERO_SHOT` although
  `level1` has 5599 training rows; Pegasus's embedded predictor would resolve it. If the
  extractor's `transformation_db` carries a namespace or version, strip it before sending
  or serve the ONNX predictor instead. Not done: which form the corpora carry is unchecked.
- **The project's own workflows are unseen.** `analyze_moisture` (soilmoisture) is
  `ZERO_SHOT`, so its estimate is the model's fallback, not a learned one. Read
  `status_counts` before using predictions for a workflow the model was not trained on.
- **The reference slot moves the number.** Re-predicting with an 8-core, 32 GB slot changed
  `inspiral-FULL_DATA-L1_ID4` from 264.5 s to 586.8 s and `level1` from 100.5 s to 100.0 s.
  Record the slot with any result; it is in every job's `runtime_prediction.features`.
