"""Submit-time runtime prediction (docs/RUNTIME_PREDICTION_PLAN.md).

The PegasusOracle service predicts a job's runtime over REST; the converter writes it to the
job record as `runtime_prediction`, and `job_selection.runtime_estimate: predicted` makes the
scheduler price with it. These tests pin:

* the mapping from a Swarm job record onto the model's inputs, and its units;
* the client against a real HTTP server (batching, errors, a service with no model);
* `best-effort` reports and continues, `required` refuses, and neither leaves a stale or
  partial annotation behind;
* the prediction never replaces `wall_time`, which is still what a simulated job sleeps for;
* `Job.estimated_wall_time` is what the cost, its cache key and the job type read;
* the converter and `predict_runtimes.py` write the annotation and its summary.
"""
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import MagicMock

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

import predict_runtimes  # noqa: E402
from pegasus_to_swarm_converter import convert_pegasus_profiles  # noqa: E402
from swarm.agents.resource_agent import ResourceAgent, resolve_runtime_estimate  # noqa: E402
from swarm.models.agent_info import AgentInfo  # noqa: E402
from swarm.models.capacities import Capacities  # noqa: E402
from swarm.models.job import Job  # noqa: E402
from swarm.prediction.client import (ReferenceSlot, RuntimePredictionError,  # noqa: E402
                                     RuntimePredictorClient, features_for_job, input_volume,
                                     pegasus_job_name, predict_jobs, resolve_mode)
from swarm.rl.context import ContextExtractor  # noqa: E402
from swarm.selection.engine import SelectionEngine  # noqa: E402


# --------------------------------------------------------------------------- #
# a stand-in for the service's api.py
# --------------------------------------------------------------------------- #

class _Service:
    """The two endpoints Swarm calls, with the response shapes of the real api.py."""

    def __init__(self, model_loaded=True, runtimes=None, fail_predict=None, drop_last=False,
                 unknown=()):
        self.model_loaded = model_loaded
        self.runtimes = runtimes or {}
        self.fail_predict = fail_predict
        self.drop_last = drop_last
        self.unknown = set(unknown)
        self.batches = []
        service = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _send(self, code, payload):
                body = json.dumps(payload).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path == "/health":
                    self._send(200, {"status": "ok", "model_loaded": service.model_loaded,
                                     "model_path": "/app/models/pegasus_oracle_model.pkl",
                                     "interval_pct": 90, "sparse_threshold": 10,
                                     "known_transformations": 42})
                else:
                    self._send(404, {"detail": "not found"})

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                request = json.loads(self.rfile.read(length) or b"{}")
                if self.path != "/predict/batch":
                    return self._send(404, {"detail": "not found"})
                if service.fail_predict:
                    return self._send(service.fail_predict, {"detail": "boom"})
                jobs = request["jobs"]
                service.batches.append(jobs)
                predictions = []
                for job in jobs:
                    runtime = service.runtimes.get(job["transformation"], 12.5)
                    status = "ZERO_SHOT" if job["transformation"] in service.unknown else "NORMAL"
                    predictions.append({
                        "job_id": job["job_id"], "transformation": job["transformation"],
                        "status": status, "predicted_runtime_s": runtime,
                        "lower_bound_s": runtime / 2 if runtime else 0,
                        "upper_bound_s": runtime * 2 if runtime else 0,
                        "interval_pct": 90, "min_wall_time_mins": 1, "max_wall_time_mins": 1,
                        "n_train": 0 if status == "ZERO_SHOT" else 30, "latent_vector": None})
                if service.drop_last:
                    predictions = predictions[:-1]
                self._send(200, {"predictions": predictions, "total_jobs": len(predictions),
                                 "status_counts": {}})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def service_factory():
    started = []

    def make(**kwargs):
        svc = _Service(**kwargs)
        started.append(svc)
        return svc

    yield make
    for svc in started:
        svc.close()


@pytest.fixture
def dead_url():
    """A URL nothing listens on."""
    svc = _Service()
    url = svc.url
    svc.close()
    return url


@pytest.fixture(autouse=True)
def _trace_estimate():
    """The estimate source is process-wide class state; never leak it between tests."""
    Job.configure_runtime_estimate("trace")
    yield
    Job.configure_runtime_estimate("trace")


def _record(job_id="wf_run0001_analyze_ID0000003", workflow="wf_run0001",
            transformation="analyze", core=2.0, ram=4.0, wall=7.0, data_in=None):
    return {
        "id": job_id, "workflow": workflow, "transformation": transformation,
        "wall_time": wall,
        "capacities": {"core": core, "ram": ram, "disk": 1.0, "gpu": 0},
        "data_in": data_in if data_in is not None else [
            {"name": "dtn1", "file": "a.dat", "size_bytes": 1000},
            {"name": "dtn1", "file": "b.dat", "size_bytes": 500}],
        "data_out": [], "exit_status": 0, "should_fail": False, "target_agent": None,
    }


# --------------------------------------------------------------------------- #
# feature mapping
# --------------------------------------------------------------------------- #

class TestFeatures:
    def test_job_request_is_the_default_slot_and_units_are_the_models(self):
        row = features_for_job(_record(core=2.0, ram=4.0), ReferenceSlot())
        assert row == {
            "job_id": "analyze_ID0000003",
            "transformation": "analyze",
            "hostname": "unknown",
            "cpu_count": 2,
            "cpu_speed": 2600.0,
            "ram": 4.0 * 1024 * 1024,          # GB -> kB
            "input_bytes_total": 1500.0,
            "input_files_count": 2,
        }

    def test_fractional_cores_round_up_and_never_reach_zero(self):
        assert features_for_job(_record(core=0.25), ReferenceSlot())["cpu_count"] == 1
        assert features_for_job(_record(core=2.5), ReferenceSlot())["cpu_count"] == 3

    def test_reference_slot_overrides_the_job_request(self):
        slot = ReferenceSlot(hostname="node.isi.edu", cpu_count=8, cpu_speed_mhz=3000.0,
                             ram_gb=32.0)
        row = features_for_job(_record(core=2.0, ram=4.0), slot)
        assert (row["hostname"], row["cpu_count"], row["cpu_speed"]) == ("node.isi.edu", 8, 3000.0)
        assert row["ram"] == 32.0 * 1024 * 1024

    def test_the_pegasus_job_name_is_sent_not_the_swarm_id(self):
        assert pegasus_job_name({"id": "wf_run0001_merge_ID7", "workflow": "wf_run0001"}) \
            == "merge_ID7"
        # No workflow recorded, or an id that does not carry it: sent as it is.
        assert pegasus_job_name({"id": "merge_ID7"}) == "merge_ID7"
        assert pegasus_job_name({"id": "other_merge_ID7", "workflow": "wf"}) == "other_merge_ID7"

    def test_transformation_falls_back_to_the_execution_block(self):
        job = _record(transformation="")
        job["execution"] = {"transformation": "from_exec", "path": "/bin/x", "arguments": []}
        assert features_for_job(job, ReferenceSlot())["transformation"] == "from_exec"

    def test_no_transformation_means_no_row(self):
        assert features_for_job(_record(transformation=""), ReferenceSlot()) is None

    def test_input_volume_prefers_the_profile_and_counts_unknown_sizes(self):
        job = _record(data_in=[{"name": "dtn1", "file": "a.dat", "size_bytes": 10}])
        profile = {"input_files_db": [{"lfn": "a", "size_bytes": 100},
                                      {"lfn": "b", "size_bytes": None},
                                      {"lfn": "c", "size_bytes": 50}]}
        assert input_volume(job, profile) == (150.0, 3, 1)
        assert input_volume(job) == (10.0, 1, 0)

    def test_profile_total_is_used_when_no_file_size_is_known(self):
        profile = {"input_files_db": [{"lfn": "a", "size_bytes": None}],
                   "total_input_size_bytes_db": 4096}
        assert input_volume(_record(), profile) == (4096.0, 1, 1)

    @pytest.mark.parametrize("kwargs", [{"cpu_count": 0}, {"cpu_speed_mhz": 0},
                                        {"ram_gb": -1}])
    def test_an_impossible_slot_is_refused(self, kwargs):
        with pytest.raises(ValueError):
            ReferenceSlot(**kwargs)


class TestMode:
    def test_default_follows_the_url(self):
        assert resolve_mode(None, None) == "off"
        assert resolve_mode(None, "http://x") == "best-effort"

    def test_unknown_mode_and_mode_without_url_are_refused(self):
        with pytest.raises(ValueError):
            resolve_mode("always", "http://x")
        with pytest.raises(ValueError):
            resolve_mode("required", None)


# --------------------------------------------------------------------------- #
# the client
# --------------------------------------------------------------------------- #

class TestClient:
    def test_batches_are_split_and_order_is_kept(self, service_factory):
        svc = service_factory(runtimes={"t0": 1.0, "t1": 2.0, "t2": 3.0, "t3": 4.0, "t4": 5.0})
        client = RuntimePredictorClient(svc.url, batch_size=2)
        rows = [features_for_job(_record(job_id=f"j{i}", workflow="", transformation=f"t{i}"),
                                 ReferenceSlot()) for i in range(5)]
        results = client.predict(rows)
        assert [len(b) for b in svc.batches] == [2, 2, 1]
        assert [r["predicted_runtime_s"] for r in results] == [1.0, 2.0, 3.0, 4.0, 5.0]

    def test_health_refuses_a_service_with_no_model(self, service_factory):
        svc = service_factory(model_loaded=False)
        with pytest.raises(RuntimePredictionError, match="no model loaded"):
            RuntimePredictorClient(svc.url).health()

    def test_http_error_and_unreachable_raise(self, service_factory, dead_url):
        svc = service_factory(fail_predict=503)
        with pytest.raises(RuntimePredictionError, match="HTTP 503"):
            RuntimePredictorClient(svc.url).predict([{"transformation": "t"}])
        with pytest.raises(RuntimePredictionError, match="unreachable"):
            RuntimePredictorClient(dead_url, timeout_s=2).health()

    def test_a_short_answer_is_refused_not_zipped(self, service_factory):
        svc = service_factory(drop_last=True)
        with pytest.raises(RuntimePredictionError, match="1 prediction"):
            RuntimePredictorClient(svc.url).predict(
                [{"job_id": "a_1", "transformation": "a"},
                 {"job_id": "b_1", "transformation": "b"}])

    def test_url_without_scheme_gets_http_and_others_are_refused(self):
        assert RuntimePredictorClient("127.0.0.1:8010/").base_url == "http://127.0.0.1:8010"
        with pytest.raises(ValueError):
            RuntimePredictorClient("file:///etc/passwd")


# --------------------------------------------------------------------------- #
# annotating job records
# --------------------------------------------------------------------------- #

class TestPredictJobs:
    def test_annotates_and_leaves_wall_time_alone(self, service_factory):
        svc = service_factory(runtimes={"analyze": 33.3})
        jobs = [_record(wall=7.0)]
        summary = predict_jobs(jobs, svc.url)
        block = jobs[0]["runtime_prediction"]
        assert jobs[0]["wall_time"] == 7.0
        assert (block["predicted_s"], block["lower_s"], block["upper_s"]) == (33.3, 16.65, 66.6)
        assert (block["status"], block["n_train"], block["source"]) == \
            ("NORMAL", 30, "pegasus-oracle")
        assert block["features"]["cpu_count"] == 2 and "job_id" not in block["features"]
        assert summary["mode"] == "best-effort"
        assert (summary["jobs"], summary["predicted"]) == (1, 1)
        assert summary["status_counts"] == {"NORMAL": 1}
        assert summary["model"]["known_transformations"] == 42
        assert summary["unpredicted"] == [] and summary["error"] is None

    def test_off_touches_nothing_and_calls_nothing(self, dead_url):
        jobs = [dict(_record(), runtime_prediction={"predicted_s": 1.0})]
        summary = predict_jobs(jobs, dead_url, mode="off")
        assert summary["mode"] == "off" and summary["url"] is None
        assert jobs[0]["runtime_prediction"] == {"predicted_s": 1.0}

    def test_statuses_are_counted_and_unknown_sizes_reported(self, service_factory):
        svc = service_factory(unknown={"novel"})
        jobs = [_record(job_id="w_a", workflow="w"),
                _record(job_id="w_b", workflow="w", transformation="novel",
                        data_in=[{"name": "dtn1", "file": "x"}])]
        summary = predict_jobs(jobs, svc.url)
        assert summary["status_counts"] == {"NORMAL": 1, "ZERO_SHOT": 1}
        assert summary["input_sizes_unknown"] == 1

    def test_best_effort_reports_a_dead_service_and_drops_stale_predictions(self, dead_url):
        jobs = [dict(_record(), runtime_prediction={"predicted_s": 99.0})]
        summary = predict_jobs(jobs, dead_url, timeout_s=2)
        assert "unreachable" in summary["error"]
        assert "runtime_prediction" not in jobs[0]
        assert summary["predicted"] == 0
        assert summary["unpredicted"] == [{"job": jobs[0]["id"], "reason": "service error"}]

    def test_required_raises_on_a_dead_service(self, dead_url):
        with pytest.raises(RuntimePredictionError, match="unreachable"):
            predict_jobs([_record()], dead_url, mode="required", timeout_s=2)

    def test_required_refuses_a_partial_result_and_leaves_no_annotation(self, service_factory):
        svc = service_factory()
        jobs = [_record(job_id="w_a", workflow="w"),
                _record(job_id="w_b", workflow="w", transformation="")]
        with pytest.raises(RuntimePredictionError, match="1 of 2 job"):
            predict_jobs(jobs, svc.url, mode="required")
        assert all("runtime_prediction" not in j for j in jobs)

    def test_best_effort_keeps_the_predictable_jobs(self, service_factory):
        svc = service_factory()
        jobs = [_record(job_id="w_a", workflow="w"),
                _record(job_id="w_b", workflow="w", transformation="")]
        summary = predict_jobs(jobs, svc.url)
        assert "runtime_prediction" in jobs[0] and "runtime_prediction" not in jobs[1]
        assert summary["unpredicted"] == [{"job": "w_b", "reason": "no transformation name"}]

    def test_an_unusable_number_is_not_a_prediction(self, service_factory):
        svc = service_factory(runtimes={"analyze": -1.0})
        jobs = [_record()]
        summary = predict_jobs(jobs, svc.url)
        assert "runtime_prediction" not in jobs[0]
        assert "unusable runtime" in summary["unpredicted"][0]["reason"]

    def test_profiles_must_be_parallel_to_jobs(self, service_factory):
        svc = service_factory()
        with pytest.raises(ValueError):
            predict_jobs([_record()], svc.url, profiles=[])


# --------------------------------------------------------------------------- #
# the job model
# --------------------------------------------------------------------------- #

def _job(wall=4.0, predicted=None, core=1.0):
    record = _record(wall=wall, core=core)
    if predicted is not None:
        record["runtime_prediction"] = {"predicted_s": predicted, "status": "NORMAL"}
    job = Job()
    job.from_dict(record)
    return job


class TestJobModel:
    def test_prediction_round_trips_and_is_omitted_when_absent(self):
        job = _job(predicted=30.0)
        again = Job()
        again.from_dict(job.to_dict())
        assert again.runtime_prediction == {"predicted_s": 30.0, "status": "NORMAL"}
        assert again.predicted_wall_time == 30.0 and again.wall_time == 4.0
        bare = _job()
        assert bare.runtime_prediction is None and bare.predicted_wall_time is None
        assert bare.to_dict()["runtime_prediction"] is None
        assert "runtime_prediction" not in bare.to_dict(compact=True)

    def test_trace_is_the_default_and_ignores_the_prediction(self):
        assert Job._RUNTIME_ESTIMATE == "trace"
        assert _job(wall=4.0, predicted=30.0).estimated_wall_time() == 4.0

    def test_predicted_uses_the_prediction_and_falls_back_without_one(self):
        Job.configure_runtime_estimate("predicted")
        assert _job(wall=4.0, predicted=30.0).estimated_wall_time() == 30.0
        assert _job(wall=4.0, predicted=0.0).estimated_wall_time() == 0.0
        assert _job(wall=4.0).estimated_wall_time() == 4.0

    @pytest.mark.parametrize("bad", ["soon", None, float("nan"), float("inf"), -3])
    def test_an_unusable_prediction_falls_back_to_the_trace(self, bad):
        Job.configure_runtime_estimate("predicted")
        job = _job(wall=4.0)
        job.runtime_prediction = {"predicted_s": bad}
        assert job.predicted_wall_time is None
        assert job.estimated_wall_time() == 4.0

    def test_unknown_source_is_refused_and_none_means_trace(self):
        with pytest.raises(ValueError, match="runtime_estimate"):
            Job.configure_runtime_estimate("oracle")
        assert Job.configure_runtime_estimate(None) == "trace"
        assert Job.configure_runtime_estimate("Predicted") == "predicted"

    def test_job_type_is_the_trace_label_under_both_sources(self):
        """`job_type` keys the failure simulation and the injected failure profile, so the
        estimate source must not move it (stop-time review, 2026-12-01)."""
        trace_label = _job(wall=4.0, predicted=30.0).job_type
        assert "_short_" in trace_label
        Job.configure_runtime_estimate("predicted")
        job = _job(wall=4.0, predicted=30.0)
        assert job.job_type == trace_label
        assert job.to_dict()["job_type"] == trace_label

    def test_decision_job_type_follows_the_estimate_and_is_never_stored(self):
        job = _job(wall=4.0, predicted=30.0)
        assert job.decision_job_type() == job.job_type
        Job.configure_runtime_estimate("predicted")
        assert "_long_" in job.decision_job_type()
        assert "_short_" in job.job_type
        assert _job(wall=4.0).decision_job_type() == _job(wall=4.0).job_type

    def test_simulated_failure_rate_ignores_the_estimate_source(self):
        label = _job(wall=4.0, predicted=30.0).job_type
        rates = {label: 0.9, label.replace("_short_", "_long_"): 0.1}

        def rate():
            job = _job(wall=4.0, predicted=30.0)
            return ResourceAgent._resolve_failure_rate(
                "1", job.job_type, {}, rates, 0.0)

        before = rate()
        Job.configure_runtime_estimate("predicted")
        assert rate() == before == 0.9

    def test_the_simulated_sleep_is_still_the_trace_wall_time(self, monkeypatch):
        Job.configure_runtime_estimate("predicted")
        slept = []
        monkeypatch.setattr("swarm.models.job.time.sleep", lambda s: slept.append(s))
        job = _job(wall=4.0, predicted=30.0)
        job.execute()
        assert sum(slept) == pytest.approx(Job.simulated_execution_seconds(4.0))


# --------------------------------------------------------------------------- #
# pricing
# --------------------------------------------------------------------------- #

def _agent():
    a = ResourceAgent.__new__(ResourceAgent)
    a.logger = MagicMock()
    a.agent_id = 1
    a.cpu_weight, a.ram_weight, a.disk_weight, a.gpu_weight, a.qpu_weight = 0.4, 0.3, 0.2, 0.1, 0.0
    a.long_job_threshold = 20.0
    a.connectivity_penalty_factor = 1.0
    a.quantum_penalty_factor = 1.0
    a.split_comm_penalty_factor = 0.0
    a.measurement_layer = None
    a.selector = SelectionEngine(
        feasible=lambda job, ag: True,
        cost=a._cost_job_on_agent,
        candidate_key=a._job_sig,
        assignee_key=a._agent_sig,
        candidate_version=lambda job: 0,
        assignee_version=lambda ag: 0,
        cache_enabled=True,
    )
    return a


def _info():
    return AgentInfo(agent_id=1, capacities=Capacities(core=8, ram=32, disk=800, gpu=0), dtns=[])


class TestPricing:
    def test_key_default_and_refusal(self):
        assert resolve_runtime_estimate({}) == "trace"
        assert resolve_runtime_estimate(None) == "trace"
        assert resolve_runtime_estimate({"runtime_estimate": "predicted"}) == "predicted"
        assert Job._RUNTIME_ESTIMATE == "predicted"
        with pytest.raises(ValueError):
            resolve_runtime_estimate({"runtime_estimate": "guess"})

    def test_shipped_config_says_trace(self):
        from swarm.utils.yaml_strict import safe_load
        with open(os.path.join(REPO, "config_swarm_multi.yml")) as fh:
            config = safe_load(fh)
        assert config["job_selection"]["runtime_estimate"] == "trace"

    def test_trace_prices_exactly_as_a_job_with_no_prediction(self):
        agent = _agent()
        assert agent._cost_job_on_agent(_job(wall=4.0, predicted=300.0), _info()) == \
            agent._cost_job_on_agent(_job(wall=4.0), _info())

    def test_predicted_prices_by_the_prediction(self):
        agent = _agent()
        Job.configure_runtime_estimate("predicted")
        # Same job type on both sides (both "long"), so only the time penalty differs.
        as_predicted = agent._cost_job_on_agent(_job(wall=25.0, predicted=300.0), _info())
        as_trace_300 = agent._cost_job_on_agent(_job(wall=300.0), _info())
        as_trace_25 = agent._cost_job_on_agent(_job(wall=25.0), _info())
        assert as_predicted == pytest.approx(as_trace_300)
        assert as_predicted > as_trace_25

    def test_the_cache_key_sees_the_estimate(self):
        agent = _agent()
        job = _job(wall=4.0, predicted=300.0)
        before = agent._job_sig(job)
        Job.configure_runtime_estimate("predicted")
        assert agent._job_sig(job) != before

    def test_bandit_context_reads_the_estimate(self):
        builder = ContextExtractor()
        job = _job(wall=4.0, predicted=20.0)
        trace = builder._job_norms(job)["wall"]
        Job.configure_runtime_estimate("predicted")
        predicted = builder._job_norms(job)["wall"]
        assert predicted == pytest.approx(1.0) and predicted > trace


# --------------------------------------------------------------------------- #
# converter and the standalone tool
# --------------------------------------------------------------------------- #

def _profiles(tmp_path, with_transformation=True):
    profiles = []
    for n, name in enumerate(["analyze", "merge"], 1):
        profiles.append({
            "run_name": "wf_run0001", "job_name": f"{name}_ID000000{n}", "job_id_db": n,
            "transformation_db": name if with_transformation else None,
            "remote_duration_sec_db": 5.0 * n, "request_cpus_db": 2,
            "request_memory_mb_db": 2048, "exitcode_db": 0,
            "input_files_db": [{"lfn": f"in{n}.dat", "site": "local", "size_bytes": 1000 * n}],
            "output_files_db": [{"lfn": f"out{n}.dat", "site": "local", "size_bytes": 10}],
            "total_input_size_bytes_db": 1000 * n,
        })
    path = tmp_path / "profiles.json"
    path.write_text(json.dumps(profiles))
    return str(path)


def _convert(tmp_path, out, **kwargs):
    return convert_pegasus_profiles(
        input_path=_profiles(tmp_path, kwargs.pop("with_transformation", True)),
        input_type="json", output_dir=str(out), dtn_names=["dtn1"], bundle=False, **kwargs)


def _load(out, name):
    with open(os.path.join(str(out), name)) as fh:
        return json.load(fh)


class TestConverter:
    def test_without_a_url_jobs_carry_the_transformation_and_no_prediction(self, tmp_path):
        out = tmp_path / "jobs"
        result = _convert(tmp_path, out)
        job = _load(out, "job_1.json")
        assert job["transformation"] == "analyze" and "runtime_prediction" not in job
        assert result["runtime_prediction"] == {"mode": "off"}
        assert _load(out, "conversion_summary.json")["runtime_prediction"] == {"mode": "off"}

    def test_predictions_land_on_the_records_and_in_the_summary(self, tmp_path, service_factory):
        svc = service_factory(runtimes={"analyze": 8.0, "merge": 80.0})
        out = tmp_path / "jobs"
        result = _convert(tmp_path, out, predict_runtime_url=svc.url,
                          prediction_slot=ReferenceSlot(cpu_speed_mhz=3000.0))
        jobs = [_load(out, "job_1.json"), _load(out, "job_2.json")]
        assert [j["runtime_prediction"]["predicted_s"] for j in jobs] == [8.0, 80.0]
        assert [j["wall_time"] for j in jobs] == [5.0, 10.0]
        sent = svc.batches[0][0]
        assert (sent["job_id"], sent["cpu_count"], sent["cpu_speed"]) == \
            ("analyze_ID0000001", 2, 3000.0)
        assert sent["ram"] == 2.0 * 1024 * 1024
        assert (sent["input_bytes_total"], sent["input_files_count"]) == (1000.0, 1)
        summary = _load(out, "conversion_summary.json")["runtime_prediction"]
        assert summary == result["runtime_prediction"]
        assert (summary["mode"], summary["predicted"]) == ("best-effort", 2)
        assert summary["reference_slot"]["cpu_speed_mhz"] == 3000.0
        # What the agents will read.
        job = Job()
        job.from_dict(jobs[1])
        assert job.predicted_wall_time == 80.0

    def test_required_refuses_before_anything_is_written(self, tmp_path, dead_url):
        out = tmp_path / "jobs"
        _convert(tmp_path, out)
        before = _load(out, "job_1.json")
        with pytest.raises(RuntimePredictionError):
            _convert(tmp_path, out, predict_runtime_url=dead_url,
                     runtime_prediction="required", prediction_timeout_s=2)
        assert _load(out, "job_1.json") == before
        assert not [n for n in os.listdir(str(out)) if n.startswith(".convert-staging")]

    def test_best_effort_converts_through_a_dead_service(self, tmp_path, dead_url):
        out = tmp_path / "jobs"
        result = _convert(tmp_path, out, predict_runtime_url=dead_url, prediction_timeout_s=2)
        assert result["jobs_written"] == 2
        assert "unreachable" in result["runtime_prediction"]["error"]
        assert "runtime_prediction" not in _load(out, "job_1.json")

    def test_required_refuses_profiles_with_no_transformation(self, tmp_path, service_factory):
        svc = service_factory()
        with pytest.raises(RuntimePredictionError, match="no transformation name"):
            _convert(tmp_path, tmp_path / "jobs", with_transformation=False,
                     predict_runtime_url=svc.url, runtime_prediction="required")


class TestAnnotateExistingCorpus:
    def test_records_and_summary_are_rewritten(self, tmp_path, service_factory):
        out = tmp_path / "jobs"
        _convert(tmp_path, out)
        svc = service_factory(runtimes={"analyze": 8.0})
        summary = predict_runtimes.annotate(str(out), svc.url)
        assert summary["predicted"] == 2
        assert _load(out, "job_1.json")["runtime_prediction"]["predicted_s"] == 8.0
        assert _load(out, "conversion_summary.json")["runtime_prediction"]["predicted"] == 2
        assert not [n for n in os.listdir(str(out)) if ".tmp-" in n]

    def test_a_failed_call_changes_no_record(self, tmp_path, dead_url):
        out = tmp_path / "jobs"
        _convert(tmp_path, out)
        before = _load(out, "job_1.json")
        summary = predict_runtimes.annotate(str(out), dead_url, timeout_s=2)
        assert summary["error"] and _load(out, "job_1.json") == before
        assert _load(out, "conversion_summary.json")["runtime_prediction"] == {"mode": "off"}

    def test_an_empty_directory_is_refused(self, tmp_path):
        with pytest.raises(RuntimePredictionError, match="no job_"):
            predict_runtimes.annotate(str(tmp_path), "http://127.0.0.1:1")
