"""Per-slot runtime prediction and prediction-error measurement
(docs/RUNTIME_PREDICTION_PLAN.md, Phases 3 and 4).

Under `job_selection.runtime_estimate: predicted_slot` a leaf agent prices each (job, agent)
pair by the prediction for that agent's slot. These tests pin:

* a lookup never waits: a miss returns None, queues the key, and is counted as a fallback;
* the cache key is (transformation, name token, bucketed input size, files, slot), and what
  is sent is the bucketed value;
* a service failure is counted and retried, never raised into the cost function;
* the cost of one job differs between two slots once their answers arrive, and a cost cached
  from the fallback is re-priced;
* coordinators, baselines and the Job-level accessor do not price by slot;
* the executing agent records its slot's prediction on the job, and it round-trips;
* the jobs CSV and the collector score both predictions against the right reference.
"""
import csv
import json
import os
import sys
from unittest.mock import MagicMock

import pandas as pd
import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from test_runtime_prediction import (  # noqa: E402,F401  (fixtures are used by name)
    _agent, _convert, _load, _record, _trace_estimate, service_factory, dead_url)

from baselines.common import configure_runtime_estimate  # noqa: E402
from evaluation.collect import prediction_metrics, slot_prediction_metrics  # noqa: E402
from plotting.data import PREDICTION_COLUMNS, save_jobs  # noqa: E402
from swarm.models.agent_info import AgentInfo  # noqa: E402
from swarm.models.capacities import Capacities  # noqa: E402
from swarm.models.job import Job  # noqa: E402
from swarm.prediction.client import RuntimePredictionError, job_inputs  # noqa: E402
from swarm.prediction.slot import SlotPredictor, bucket_bytes, name_token  # noqa: E402


class _FakeClient:
    """Answers `cpu_count * 10` seconds, so two slots give two numbers."""
    base_url = "http://fake"
    timeout_s = 0.1

    def __init__(self):
        self.calls = []
        self.fail = False
        self.unusable = False

    def health(self):
        return {"model_loaded": True, "known_transformations": 7}

    def predict(self, rows):
        if self.fail:
            raise RuntimePredictionError("http://fake is unreachable: boom")
        self.calls.append([dict(r) for r in rows])
        return [{"predicted_runtime_s": None if self.unusable else r["cpu_count"] * 10.0,
                 "lower_bound_s": r["cpu_count"] * 5.0, "upper_bound_s": r["cpu_count"] * 20.0,
                 "interval_pct": 90, "status": "NORMAL", "n_train": 30} for r in rows]


def _predictor(**kwargs):
    client = _FakeClient()
    return SlotPredictor(url="", client=client, logger=MagicMock(), **kwargs), client


def _job(**kwargs):
    job = Job()
    job.from_dict(_record(**kwargs))
    return job


SMALL = Capacities(core=2, ram=8, disk=100, gpu=0)
LARGE = Capacities(core=16, ram=64, disk=100, gpu=0)


class TestHelpers:
    def test_bucket_bytes(self):
        assert bucket_bytes(1549, 2) == 1500
        assert bucket_bytes(1551, 2) == 1600
        assert bucket_bytes(1549, 0) == 1549
        assert bucket_bytes(0, 2) == 0
        assert bucket_bytes(None, 2) == 0
        assert bucket_bytes(float("nan"), 2) == 0

    def test_name_token(self):
        assert name_token("analyze_ID0000003") == "analyze"
        assert name_token("merge-all_ID1") == "merge"
        assert name_token("") == "unknown"


class TestSlotPredictor:
    def test_miss_does_not_wait_and_is_answered_later(self):
        predictor, client = _predictor()
        job = _job()
        assert predictor.lookup(job, SMALL) is None
        assert client.calls == []                      # nothing was sent on the caller
        assert predictor.stats()["pending"] == 1
        assert predictor.drain_once() == 1
        block = predictor.lookup(job, SMALL)
        assert block["predicted_s"] == 20.0 and block["scope"] == "slot"
        stats = predictor.stats()
        assert (stats["lookups"], stats["hits"], stats["fallbacks"]) == (2, 1, 1)
        assert stats["generation"] == 1

    def test_row_carries_the_slot_and_the_bucketed_size(self):
        predictor, client = _predictor()
        predictor.lookup(_job(), LARGE)                # inputs: 1500 bytes in 2 files
        predictor.drain_once()
        row = client.calls[0][0]
        assert row["cpu_count"] == 16
        assert row["ram"] == 64 * 1024 * 1024          # kB
        assert row["cpu_speed"] == 2600.0 and row["hostname"] == "unknown"
        assert row["transformation"] == "analyze" and row["job_id"] == "analyze"
        assert row["input_bytes_total"] == 1500 and row["input_files_count"] == 2

    def test_same_bucket_shares_one_entry_and_another_slot_does_not(self):
        predictor, client = _predictor()
        near = _job(job_id="wf_run0001_analyze_ID0000009", data_in=[
            {"name": "dtn1", "file": "a.dat", "size_bytes": 1010},
            {"name": "dtn1", "file": "b.dat", "size_bytes": 500}])
        predictor.lookup(_job(), SMALL)
        predictor.lookup(near, SMALL)                  # 1510 bytes -> the 1500 bucket
        predictor.lookup(_job(), LARGE)
        predictor.drain_once()
        assert len(client.calls[0]) == 2
        assert predictor.lookup(near, SMALL)["predicted_s"] == 20.0
        assert predictor.lookup(_job(), LARGE)["predicted_s"] == 160.0

    def test_exact_sizes_when_bucketing_is_off(self):
        predictor, client = _predictor(input_size_sig_digits=0)
        predictor.lookup(_job(data_in=[{"name": "d", "file": "a", "size_bytes": 1549}]), SMALL)
        predictor.drain_once()
        assert client.calls[0][0]["input_bytes_total"] == 1549

    def test_no_transformation_is_counted_and_never_queued(self):
        predictor, client = _predictor()
        assert predictor.lookup(_job(transformation=""), SMALL) is None
        stats = predictor.stats()
        assert stats["no_inputs"] == 1 and stats["pending"] == 0 and stats["fallbacks"] == 0

    def test_unusable_slot_is_counted_as_a_price_without_a_prediction(self):
        predictor, _client = _predictor()
        assert predictor.lookup(_job(), Capacities(core=0, ram=8, disk=1, gpu=0)) is None
        stats = predictor.stats()
        assert stats["lookups"] == 1 and stats["no_slot"] == 1 and stats["pending"] == 0

    def test_every_counted_lookup_has_exactly_one_outcome(self):
        predictor, _client = _predictor()
        predictor.lookup(_job(), SMALL)                                     # fallback
        predictor.drain_once()
        predictor.lookup(_job(), SMALL)                                     # hit
        predictor.lookup(_job(transformation=""), SMALL)                    # no inputs
        predictor.lookup(_job(), Capacities(core=0, ram=8, disk=1, gpu=0))  # no slot
        st = predictor.stats()
        assert st["lookups"] == 4 == st["hits"] + st["fallbacks"] + st["no_inputs"] + st["no_slot"]

    def test_service_failure_is_counted_and_retried_after_the_delay(self):
        predictor, client = _predictor(retry_s=0.0)
        client.fail = True
        job = _job()
        predictor.lookup(job, SMALL)
        assert predictor.drain_once() == 1             # did not raise
        stats = predictor.stats()
        assert stats["errors"] == 1 and stats["cached"] == 0 and "unreachable" in stats["last_error"]
        client.fail = False
        assert predictor.lookup(job, SMALL) is None    # retry_s elapsed: queued again
        predictor.drain_once()
        assert predictor.lookup(job, SMALL)["predicted_s"] == 20.0

    def test_failed_key_is_not_requeued_before_the_retry_delay(self):
        predictor, client = _predictor(retry_s=3600.0)
        client.fail = True
        predictor.lookup(_job(), SMALL)
        predictor.drain_once()
        predictor.lookup(_job(), SMALL)
        assert predictor.stats()["pending"] == 0

    def test_unusable_answer_is_not_cached(self):
        predictor, client = _predictor()
        client.unusable = True
        predictor.lookup(_job(), SMALL)
        predictor.drain_once()
        stats = predictor.stats()
        assert stats["unusable"] == 1 and stats["cached"] == 0 and stats["generation"] == 0

    def test_uncounted_read_and_prefetch_leave_the_counters_alone(self):
        predictor, _client = _predictor()
        predictor.prefetch(_job(), [SMALL, LARGE, None])
        assert predictor.stats()["pending"] == 2
        predictor.drain_once()
        assert predictor.lookup(_job(), SMALL, count=False)["predicted_s"] == 20.0
        assert predictor.stats()["lookups"] == 0

    def test_cache_is_bounded(self):
        predictor, _client = _predictor(cache_max=1)
        predictor.prefetch(_job(), [SMALL, LARGE])
        predictor.drain_once()
        stats = predictor.stats()
        assert stats["cached"] == 1 and stats["evicted"] == 1

    def test_worker_thread_fills_the_cache(self, service_factory):
        svc = service_factory(runtimes={"analyze": 42.0})
        predictor = SlotPredictor(url=svc.url, logger=MagicMock())
        predictor.start()
        try:
            job = _job()
            predictor.lookup(job, SMALL)
            import time
            deadline = time.time() + 5
            while predictor.lookup(job, SMALL, count=False) is None and time.time() < deadline:
                time.sleep(0.02)
            assert predictor.lookup(job, SMALL)["predicted_s"] == 42.0
            assert predictor.stats()["model"]["known_transformations"] == 42
        finally:
            predictor.stop()

    def test_unreachable_service_never_raises(self, dead_url):
        predictor = SlotPredictor(url=dead_url, timeout_s=0.5, logger=MagicMock())
        predictor.lookup(_job(), SMALL)
        predictor.drain_once()
        assert predictor.stats()["errors"] == 1

    def test_config_refusals(self):
        with pytest.raises(ValueError, match="slot_prediction.url"):
            SlotPredictor.from_config({})
        with pytest.raises(ValueError, match="unknown key"):
            SlotPredictor.from_config({"url": "http://x", "ulr": "http://y"})
        with pytest.raises(ValueError, match="cpu_speed_mhz"):
            SlotPredictor.from_config({"url": "http://x", "cpu_speed_mhz": 0})


class TestJobModel:
    def test_inputs_are_derived_and_round_trip(self):
        job = _job()
        assert job.prediction_inputs == {
            "transformation": "analyze", "job_name": "analyze_ID0000003",
            "input_bytes_total": 1500.0, "input_files_count": 2}
        stored = job.to_dict()
        assert "workflow" not in stored                 # the record alone could not re-derive it
        again = Job()
        again.from_dict(stored)
        assert again.prediction_inputs == job.prediction_inputs

    def test_no_transformation_means_no_inputs(self):
        assert _job(transformation="").prediction_inputs is None
        assert job_inputs({"id": "x", "data_in": []}) is None

    def test_slot_prediction_round_trips_beside_the_submit_time_one(self):
        record = _record()
        record["runtime_prediction"] = {"predicted_s": 9.0, "status": "NORMAL"}
        job = Job()
        job.from_dict(record)
        job.slot_prediction = {"predicted_s": 3.0, "status": "SPARSE", "scope": "slot"}
        again = Job()
        again.from_dict(job.to_dict())
        assert again.slot_prediction["predicted_s"] == 3.0
        assert again.runtime_prediction["predicted_s"] == 9.0
        assert again.wall_time == 7.0

    def test_job_level_estimate_under_predicted_slot_is_the_submit_time_one(self):
        record = _record(wall=4.0)
        record["runtime_prediction"] = {"predicted_s": 30.0, "status": "NORMAL"}
        job = Job()
        job.from_dict(record)
        Job.configure_runtime_estimate("predicted_slot")
        assert job.estimated_wall_time() == 30.0
        assert "long" in job.decision_job_type()
        assert "short" in job.job_type                  # the trace label does not move
        assert "medium" in job.job_type_for(10.0)


def _slot_agent(level=0):
    agent = _agent()
    agent.topology = MagicMock()
    agent.topology.level = level
    agent.runtime_estimate = "predicted_slot"
    agent.slot_predictor, client = _predictor()
    return agent, client


def _info(agent_id, caps):
    return AgentInfo(agent_id=agent_id, capacities=caps, dtns=[])


class TestPricing:
    def test_fallback_until_the_answer_then_the_slot_decides(self):
        Job.configure_runtime_estimate("predicted_slot")
        agent, _client = _slot_agent()
        job = _job(wall=4.0)
        before = agent.compute_job_cost(job, LARGE, {})
        assert agent.slot_predictor.stats()["fallbacks"] == 1
        agent.slot_predictor.drain_once()               # LARGE -> 160 s
        after = agent.compute_job_cost(job, LARGE, {})
        assert after > before                           # 160 s is past the long-job threshold

        plain = _agent()
        plain.topology = MagicMock()
        plain.topology.level = 0
        plain.slot_predictor = None
        assert before == pytest.approx(plain.compute_job_cost(job, LARGE, {}))

    def test_one_job_two_slots_two_runtimes(self):
        Job.configure_runtime_estimate("predicted_slot")
        agent, _client = _slot_agent()
        agent.long_job_threshold = 1000.0               # isolate the time penalty's slope
        job = _job(core=1.0, ram=1.0)
        for caps in (SMALL, LARGE):
            agent.compute_job_cost(job, caps, {})
        agent.slot_predictor.drain_once()
        small, large = (agent.slot_predictor.lookup(job, c)["predicted_s"] for c in (SMALL, LARGE))
        assert (small, large) == (20.0, 160.0)

        def penalty(runtime):
            return 1 + (runtime / 1000.0) ** 2
        plain = _agent()                                # same estimate, no predictor: wall 7 s
        plain.topology = MagicMock()
        plain.topology.level = 0
        plain.slot_predictor = None
        plain.long_job_threshold = 1000.0
        # 20 s and 7 s are both `medium`, so only the time penalty differs.
        assert agent.compute_job_cost(job, SMALL, {}) / plain.compute_job_cost(job, SMALL, {}) \
            == pytest.approx(penalty(20.0) / penalty(7.0))
        # 160 s is `long` on the large slot: the job's decision type follows the slot too.
        assert agent.compute_job_cost(job, LARGE, {}) > plain.compute_job_cost(job, LARGE, {})

    def test_cached_fallback_cost_is_repriced_when_the_answer_lands(self):
        Job.configure_runtime_estimate("predicted_slot")
        agent, _client = _slot_agent()
        job = _job(wall=4.0)
        info = _info(1, LARGE)
        agent._committed = lambda *a, **k: None
        agent._open_proposal_ids = lambda: []
        first = agent.selector.compute_cost_matrix([info], [job])[0][0]
        sig_before = agent._job_sig(job)
        agent.slot_predictor.drain_once()
        assert agent._job_sig(job) != sig_before
        second = agent.selector.compute_cost_matrix([info], [job])[0][0]
        assert second > first

    def test_coordinator_does_not_price_by_slot(self):
        Job.configure_runtime_estimate("predicted_slot")
        agent, client = _slot_agent(level=1)
        agent.compute_job_cost(_job(), LARGE, {})
        agent._prefetch_slot_predictions(_job())
        assert agent.slot_predictor.stats()["lookups"] == 0
        assert agent.slot_predictor.stats()["pending"] == 0 and client.calls == []

    def test_prefetch_queues_own_and_peer_slots(self):
        agent, _client = _slot_agent()
        type(agent).capacities = property(lambda self: SMALL)
        try:
            agent.neighbor_map = {2: _info(2, LARGE), 3: _info(3, SMALL)}
            agent._prefetch_slot_predictions(_job())
            assert agent.slot_predictor.stats()["pending"] == 2     # two distinct slots
        finally:
            del type(agent).capacities

    def test_predictor_is_built_only_under_predicted_slot(self):
        agent = _agent()
        agent.runtime_estimate = "predicted"
        assert agent._make_slot_predictor({"slot_prediction": {"url": "http://x"}}) is None
        assert "IGNORED" in agent.logger.warning.call_args[0][0]
        agent.runtime_estimate = "predicted_slot"
        with pytest.raises(ValueError, match="slot_prediction.url"):
            agent._make_slot_predictor({})

    def test_baselines_refuse_the_slot_estimate(self):
        with pytest.raises(ValueError, match="not implemented for the baselines"):
            configure_runtime_estimate({"job_selection": {"runtime_estimate": "predicted_slot"}})
        assert Job._RUNTIME_ESTIMATE == "trace"


class TestConverterInputs:
    def test_converter_writes_prediction_inputs_from_the_profile(self, tmp_path):
        out = tmp_path / "jobs"
        _convert(tmp_path, out)
        job = _load(out, "job_1.json")
        assert job["prediction_inputs"] == {
            "transformation": "analyze", "job_name": "analyze_ID0000001",
            "input_bytes_total": 1000.0, "input_files_count": 1}

    def test_no_transformation_no_inputs(self, tmp_path):
        out = tmp_path / "jobs"
        _convert(tmp_path, out, with_transformation=False)
        assert "prediction_inputs" not in _load(out, "job_1.json")


def _csv_job(job_id, wall, predicted=None, status="NORMAL", slot=None, started=100.0,
             duration=None):
    record = _record(job_id=job_id, wall=wall)
    if predicted is not None:
        record["runtime_prediction"] = {"predicted_s": predicted, "lower_s": predicted / 2,
                                        "upper_s": predicted * 2, "status": status}
    if slot is not None:
        record["runtime_prediction_slot"] = {"predicted_s": slot, "lower_s": slot / 2,
                                             "upper_s": slot * 2, "status": status}
    record.update(state=5, leader_id=1, submitted_at={"0": 90.0}, assigned_at={"0": 95.0},
                  started_at={"0": started},
                  completed_at={"0": started + (duration if duration is not None else wall)})
    return record


def _frame(tmp_path, records):
    save_jobs(records, str(tmp_path))
    frame = pd.read_csv(tmp_path / "all_jobs.csv")
    assert len(frame) == len(records), "a record landed in pending_jobs.csv"
    return frame


class TestMeasurement:
    def test_csv_carries_trace_and_both_predictions(self, tmp_path):
        save_jobs([_csv_job("wf_run0001_a_ID1", 10.0, predicted=20.0, slot=12.0),
                   _csv_job("wf_run0001_b_ID2", 5.0)], str(tmp_path))
        with open(tmp_path / "all_jobs.csv") as fh:
            rows = list(csv.DictReader(fh))
        assert set(PREDICTION_COLUMNS) <= set(rows[0])
        by_id = {r["job_id"]: r for r in rows}
        a, b = by_id["wf_run0001_a_ID1"], by_id["wf_run0001_b_ID2"]
        assert (float(a["wall_time"]), float(a["predicted_s"]), float(a["slot_predicted_s"])) \
            == (10.0, 20.0, 12.0)
        assert a["prediction_status"] == "NORMAL" and float(a["predicted_upper_s"]) == 40.0
        assert b["predicted_s"] == "" and b["slot_predicted_s"] == "" and float(b["wall_time"]) == 5.0

    def test_error_against_the_trace_split_by_status(self, tmp_path):
        frame = _frame(tmp_path, [
            _csv_job("wf_run0001_a_ID1", 10.0, predicted=20.0),                  # x2
            _csv_job("wf_run0001_b_ID2", 10.0, predicted=10.0),                  # x1
            _csv_job("wf_run0001_c_ID3", 1.0, predicted=100.0, status="ZERO_SHOT"),
            _csv_job("wf_run0001_d_ID4", 4.0),                                   # unpredicted
        ])
        out = prediction_metrics(frame, {"1": {"execution_mode": "simulate"}})
        assert out["pred_reference"] == "trace"
        assert (out["pred_jobs"], out["pred_jobs_unpredicted"], out["pred_scored"]) == (3, 1, 3)
        assert out["pred_median_ratio"] == 2.0
        assert out["pred_normal_scored"] == 2 and out["pred_normal_median_ratio"] == 1.5
        assert out["pred_normal_median_ape_pct"] == 50.0
        assert out["pred_zero_shot_scored"] == 1 and out["pred_zero_shot_median_ratio"] == 100.0
        assert out["pred_mae_s"] == pytest.approx((10 + 0 + 99) / 3)
        # a: 10 in [10, 40]; b: 10 in [5, 20]; c: 1 not in [50, 200]
        assert out["pred_interval_coverage_pct"] == pytest.approx(200 / 3)
        assert "pred_sparse_scored" not in out            # no SPARSE job: absent, not zero
        assert not any(k.startswith("slotpred_") for k in out)

    def test_real_runs_are_scored_against_the_measured_runtime(self, tmp_path):
        frame = _frame(tmp_path, [
            _csv_job("wf_run0001_a_ID1", 10.0, predicted=20.0, slot=40.0, duration=40.0),
            _csv_job("wf_run0001_b_ID2", 10.0, predicted=20.0, slot=40.0, duration=40.0),
            _csv_job("wf_run0001_c_ID3", 10.0, predicted=20.0, slot=40.0, duration=40.0)])
        real = prediction_metrics(frame, {"1": {"execution_mode": "real"}})
        assert real["pred_reference"] == "measured"
        assert real["pred_median_ratio"] == 0.5 and real["slotpred_median_ratio"] == 1.0
        mixed = prediction_metrics(frame, {"1": {"execution_mode": "real"},
                                           "2": {"execution_mode": "simulate"}})
        assert mixed["pred_reference"] == "trace" and mixed["pred_median_ratio"] == 2.0

    def test_spearman_needs_variation(self, tmp_path):
        frame = _frame(tmp_path, [
            _csv_job("wf_run0001_a_ID1", 1.0, predicted=5.0),
            _csv_job("wf_run0001_b_ID2", 2.0, predicted=9.0),
            _csv_job("wf_run0001_c_ID3", 3.0, predicted=7.0)])
        assert prediction_metrics(frame, {})["pred_spearman"] == pytest.approx(0.5)

    def test_absent_when_nothing_is_predicted_or_the_export_is_old(self, tmp_path):
        frame = _frame(tmp_path, [_csv_job("wf_run0001_a_ID1", 10.0)])
        assert prediction_metrics(frame, {}) == {}
        assert prediction_metrics(frame.drop(columns=["wall_time"]), {}) == {}

    def test_slot_counters_sum_over_the_fleet(self):
        agents = {
            "1": {"slot_prediction": {"lookups": 10, "hits": 6, "fallbacks": 3, "no_inputs": 1,
                                      "requests": 2, "rows": 4, "errors": 0, "unusable": 0}},
            "2": {"slot_prediction": {"lookups": 4, "hits": 0, "fallbacks": 4, "no_inputs": 0,
                                      "requests": 1, "rows": 0, "errors": 1, "unusable": 0}},
            "3": {"slot_prediction": None},
        }
        out = slot_prediction_metrics(agents)
        assert out["slotpred_agents"] == 2 and out["slotpred_lookups"] == 14
        # Every price made without a slot prediction counts, not only the pending ones.
        assert out["slotpred_bypassed"] == 8
        assert out["slotpred_fallback_share"] == pytest.approx(8 / 14)
        assert out["slotpred_agents_with_errors"] == 1
        assert slot_prediction_metrics({"3": {"slot_prediction": None}}) == {}

    def test_executing_agent_records_its_slot_prediction(self):
        agent, _client = _slot_agent()
        job = _job()
        agent.slot_predictor.prefetch(job, [SMALL])
        agent.slot_predictor.drain_once()
        type(agent).capacities = property(lambda self: SMALL)
        try:
            agent._record_slot_prediction(job)
        finally:
            del type(agent).capacities
        assert json.loads(json.dumps(job.to_dict()))["runtime_prediction_slot"]["predicted_s"] == 20.0

    def test_recording_can_never_fail_the_job(self):
        agent, _client = _slot_agent()
        job = _job()
        agent._record_slot_prediction(job)     # this stub has no `capacities`: it raises inside
        assert job.slot_prediction is None
        agent.logger.debug.assert_called()
