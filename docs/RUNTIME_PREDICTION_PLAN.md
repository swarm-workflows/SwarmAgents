# Runtime prediction integration plan

Integrating the Pegasus runtime predictor (PegasusOracle) into SwarmAgents: a prediction
service runs in its own container, Swarm calls its REST API, and the predicted runtime is
carried on each job and optionally used when pricing it.

- Service code: <https://github.com/pegasus-isi/Jobs-Runtime-Prediction>
- Model: <https://github.com/pegasus-isi/pegasus/tree/main/packages/pegasus-runtime/src/Pegasus/runtime/models>

Status (2026-12-01): Phases 1 to 3 are implemented, and Phase 4's error columns and campaign
arm are in place. Smoke-tested against the real `api.py` serving the Pegasus
`pegasus_oracle_model.pkl` (§6) and run locally end to end (§7). Open: Phase 0's parity
check, the campaign on the remote fleet, and time-weighting the backlog (§4, Phase 4).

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

### Phase 3: per-agent prediction (done)

`job_selection.runtime_estimate: predicted_slot`. A leaf agent prices each (job, agent)
pair by the prediction for that agent's slot (its cores and RAM), which is the only way to
use the model's host features: its own slot and each peer's, since the cost matrix prices
both.

- `swarm/prediction/slot.py`, `SlotPredictor`: a cache filled by one background thread per
  agent. `lookup()` never waits. A miss returns None and queues the key, the cost function
  prices with the submit-time estimate (then the trace `wall_time`), and the miss is
  counted as a fallback. Jobs are also queued as they enter the pending queue (own slot
  and peers'), so most answers are cached before the first price.
- Cache key: transformation, leading token of the Pegasus job name (all the service reads
  of it), input bytes rounded to `input_size_sig_digits` (default 2; 0 = exact), input file
  count, slot cores, slot RAM. The rounded size is what is sent, so an entry is the model's
  answer for exactly the features recorded in it.
- The cost cache key carries the predictor's generation, so a cost priced from a fallback
  is re-priced once answers land. The time penalty and the per-type weights both read the
  slot's runtime (`Job.job_type_for`).
- A service failure never reaches the cost function: the key is retried after `retry_s`,
  and `errors` counts it. There is no startup refusal for an unreachable service; the
  validity column is `slotpred_fallback_share`, the share of all prices made without a
  slot prediction for any reason (answer pending or failed, no transformation name,
  unusable slot; the three counts are exported separately).
- Where there is no slot to price, the estimate is `predicted`: coordinators (their
  capacities are a subtree aggregate), the bandit context, jobs with no transformation
  name, and `Job.estimated_wall_time()` itself. The centralized baselines refuse
  `predicted_slot`.
- Job records carry `prediction_inputs` (transformation, job name, input bytes, file
  count), written by the converter from the profile and otherwise derived by
  `Job.from_dict`, so a corpus needs no submit-time prediction to be priced by slot.
- The executing agent writes its own slot's prediction to the record as
  `runtime_prediction_slot`, beside the submit-time `runtime_prediction`.
- Config, read only under `predicted_slot` (`url` required, unknown keys refused):

  ```yaml
  job_selection:
    runtime_estimate: predicted_slot
    slot_prediction:
      url: http://database:8010
      cpu_speed_mhz: 2600        # one value for every slot; Swarm records no CPU speed
      hostname: unknown
      timeout_s: 5
      input_size_sig_digits: 2
      retry_s: 30
  ```

- Every agent must reach the URL. The compose entry publishes the service on
  `127.0.0.1` only; a remote fleet needs it on the internal interface, and not beyond it
  (§2, fact 5).

Not done: LLM agents' prompts still read the trace `wall_time`; CPU speed is one
configured constant, not measured per host.

### Phase 4: measurement (columns and arm done; campaign and backlog open)

- **Error columns (done).** Every jobs CSV carries `wall_time`, `predicted_s`,
  `predicted_lower_s`, `predicted_upper_s`, `prediction_status` and the `slot_*`
  equivalents. `evaluation/collect.py` reports, for the submit-time prediction (`pred_*`)
  and the per-slot one (`slotpred_*`): jobs predicted, unpredicted and unscored, then
  `median_ratio` (predicted / reference), `median_ape_pct`, `mae_s`, `spearman`,
  `interval_coverage_pct`, and the first three again per status (`pred_normal_*`,
  `pred_zero_shot_*`, ...). `pred_reference` says what the prediction was scored against:
  the measured runtime when every agent ran `execution.mode: real`, otherwise the trace
  `wall_time`, because a simulated job sleeps a clamped `wall_time`.
- **Slot predictor counters (done).** `slotpred_lookups`, `_hits`, `_bypassed`,
  `_fallback_share`, `_fallbacks`, `_no_inputs`, `_no_slot`, `_errors`, `_agents_with_errors`, from each agent's metrics payload.
- **Campaign arm (done, not yet run on the fleet).** `campaigns/pred-arm.yml`: one corpus,
  one seeded Mesh-30 fleet, three cells that differ only in `runtime_estimate`; configs
  from `campaigns/make_pred_configs.py`. A local rehearsal is in §7.
- **Time-weighting the utilization backlog (open).** The plan made this conditional on the
  arm showing that the time penalty alone moves nothing. The local rehearsal cannot settle
  that (§7), so it waits for the fleet campaign on a workload the model knows.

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
#      runtime_estimate: predicted          # or predicted_slot, with slot_prediction.url

# 5. The three-arm comparison
python3 campaigns/make_pred_configs.py --url http://database:8010
python campaign.py campaigns/pred-arm.yml --dry-run
```

Tests: `tests/test_runtime_prediction.py`, `tests/test_slot_prediction.py`.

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

## 7. Local rehearsal of the three arms (2026-12-01)

Ten agents on one machine (mesh, Snow, `--seed 42`, so one fleet), the 547-job `pegasus`
profile set converted with predictions from the real service, sleeps capped at 10 s, three
repeats per arm through `campaign.py`. All nine runs ended `ok`: 547 of 547 jobs completed,
the same 10 non-zero exits replayed from the trace, 0 jobs run twice.

| | `trace` | `predicted` | `predicted_slot` |
|---|---|---|---|
| Makespan (s), three runs | 259, 197, 217 | 211, 208, 203 | 230, 214, 214 |
| Scheduling latency, mean (s) | 20.5, 21.8, 22.3 | 21.4, 20.3, 20.9 | 19.9, 18.9, 19.8 |
| Scheduling latency, p95 (s) | 51.8, 54.9, 52.6 | 52.2, 50.2, 49.5 | 49.0, 46.6, 48.6 |
| Jain fairness | 0.40 | 0.40 | 0.40 |
| Prices made without a slot prediction | n/a | n/a | 2.3 %, 2.3 %, 2.3 % |
| of which: answer not yet arrived | n/a | n/a | 0.3 %, 0.5 %, 0.4 % |
| Slot predictor errors | n/a | n/a | 0 |

Prediction error against the trace `wall_time` (identical in every run, since the corpus
and the slots are fixed):

| Status | Jobs | Submit-time, median predicted / recorded | Per-slot, median predicted / recorded |
|--------|------|-----|-----|
| `NORMAL` | 138 | 1.6 | 1.8 to 1.9 |
| `ZERO_SHOT` | 399 | 241 | 429 |

Ten jobs have no transformation name and no prediction. Rank correlation over all 537
predicted jobs is negative (-0.10 submit-time, -0.20 per-slot), and 13 % of recorded
runtimes fall inside the submit-time 90 % interval.

What this shows, and what it does not:

- **The mechanism works.** Per-slot prediction ran with no service errors. 2.3 % of prices
  were made without a slot prediction: about 2 % for the ten jobs that have no
  transformation name, and under 0.5 % because the answer had not arrived yet.
- **No scheduling effect can be claimed.** Makespan overlaps across all three arms.
  Mean scheduling latency under `predicted_slot` was below every `trace` run (18.9 to 19.9 s
  against 20.5 to 22.3 s), but that is three repeats on one machine.
- **The model does not fit this workload.** Three quarters of the jobs are `ZERO_SHOT`,
  and their estimates are two orders of magnitude above the recorded runtimes. An arm run
  on this corpus measures the model's fallback, not the model.
- **Per-slot is not more accurate here.** On the `NORMAL` jobs it is slightly worse than
  the reference slot. A possible reason, not tested: the fleet's slots (8 to 32 cores) are
  far from the 1-core request the reference slot assumes and from the hosts the model was
  trained on.

So the condition for time-weighting the backlog ("the time penalty alone moves nothing")
is not decided by this rehearsal. It needs the fleet campaign on a workload whose
transformations the model has seen.
