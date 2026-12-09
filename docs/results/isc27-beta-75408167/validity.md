# Validity, per run (written by agg.py)

174 runs in 58 cells; 10 runs flagged. Completion is measured against the jobs the run saw (`completion_pct_of_seen`; the declared job count is not recorded per run), and a job counts as completed when it finished, whatever its exit status: injected failures (`exit_failures`) are not flagged here. Within that definition, every run completed every job it saw and none executed a job twice unless listed with that flag below. A job retired by the leaves as infeasible is not counted as completed (job 3067 in e8-hier990-snow-linucb-shared/run02, see README.md). Dropped sends and restarts are reported, not errors.

| source | cell | run | flags |
|---|---|---|---|
| isc27-beta | e1-hier270-sp-analytic | run01 | sends dropped (113,813); restarts (2) |
| isc27-beta | e1-hier270-sp-analytic | run02 | sends dropped (47,081) |
| isc27-beta | e1-hier270-sp-analytic | run03 | sends dropped (69,112) |
| isc27-beta | e1-mesh120-snow-analytic | run02 | restarts (1) |
| isc27-beta | e1-mesh180-snow-analytic | run01 | restarts (3) |
| isc27-beta | e1-mesh180-snow-analytic | run03 | restarts (4) |
| isc27-beta | e8-hier990-pbft-analytic | run01 | sends dropped (12,448) |
| isc27-beta | e8-hier990-pbft-linucb-shared | run01 | restarts (1) |
| isc27-beta | e8-hier990-pbft-linucb-shared | run02 | restarts (4) |
| isc27-beta | e8-hier990-snow-linucb-shared | run02 | completed 99.9875 % |
