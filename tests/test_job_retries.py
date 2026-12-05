"""runtime.job_retries: a job that fails at the executing agent is re-run there, and the
coordinator's bandit still learns from the first attempt (ISC'27 retry cells, 2026-12-05)."""
import os
import sys
from unittest.mock import MagicMock

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
sys.path.insert(0, os.path.join(REPO, "tests"))

from swarm.models.job import Job  # noqa: E402


def _agent(retries):
    from swarm.agents.resource_agent import ResourceAgent
    from swarm.queue.simple_queue import SimpleQueue
    from swarm.utils.metrics import Metrics
    a = ResourceAgent.__new__(ResourceAgent)
    a.logger = MagicMock()
    a.agent_id = 5
    a.runtime_config = {"job_retries": retries}
    a.metrics = Metrics()
    a.failure_sim_enabled = False
    a.queues = MagicMock()
    a.queues.ready_queue = SimpleQueue()
    a.start_idle = lambda: None
    a._persist_completion = MagicMock()
    a._publish_locations = MagicMock(return_value={})
    return a


def _job(outcomes):
    """A job whose successive executions exit with `outcomes`."""
    j = Job()
    j.job_id = "j1"
    seq = iter(outcomes)
    calls = []

    def run():
        calls.append(1)
        j.exit_status = next(seq)
    j.execute = run
    return j, calls


def test_default_is_one_attempt():
    a = _agent(0)
    j, calls = _job([1, 0])
    a.execute_job(j)
    assert len(calls) == 1 and j.exit_status == 1
    assert j.attempts == 1 and j.first_exit_status == 1


def test_a_failed_job_is_retried_until_it_succeeds():
    a = _agent(3)
    j, calls = _job([1, 1, 0, 0])
    a.execute_job(j)
    assert len(calls) == 3 and j.exit_status == 0
    assert j.attempts == 3 and j.first_exit_status == 1
    assert a.job_retries_done == 2
    # one execution of the decision, however many attempts
    assert a.metrics.executed_jobs.count("j1") == 1
    assert a._persist_completion.call_count == 1


def test_retries_stop_at_the_cap():
    a = _agent(2)
    j, calls = _job([1, 1, 1, 1])
    a.execute_job(j)
    assert len(calls) == 3 and j.exit_status == 1 and j.attempts == 3


def test_a_success_is_not_retried():
    a = _agent(3)
    j, calls = _job([0])
    a.execute_job(j)
    assert len(calls) == 1 and j.first_exit_status == 0


def test_the_fields_round_trip_and_default_for_old_records():
    j = Job()
    j.job_id = "j1"
    j.attempts, j.first_exit_status = 3, 1
    k = Job()
    k.from_dict(j.to_dict())
    assert (k.attempts, k.first_exit_status) == (3, 1)
    d = j.to_dict()
    d.pop("attempts"), d.pop("first_exit_status")
    old = Job()
    old.from_dict(d)
    assert (old.attempts, old.first_exit_status) == (1, None)


def test_bad_config_means_no_retries():
    assert _agent("x").job_retries == 0
    assert _agent(-2).job_retries == 0


def _coordinator_outcome(child_record):
    from test_reward_timing import make_coordinator, _delegate
    a = make_coordinator({"delegation_timeout_s": 10.0})
    _delegate(a, "j1", group=1, ago_s=5.0)
    a.repository.child_view[("j1", 1)] = child_record
    a._monitor_delegated_jobs()
    call = a.mab_manager.report_outcome.call_args
    return call.args[2] if len(call.args) > 2 else call.kwargs["success"]


def test_the_bandit_hears_the_first_attempt_not_the_retried_success():
    from swarm.models.object import ObjectState
    assert _coordinator_outcome({"state": ObjectState.COMPLETE.value, "exit_status": 0,
                                 "first_exit_status": 1, "attempts": 2}) is False
    assert _coordinator_outcome({"state": ObjectState.COMPLETE.value, "exit_status": 0,
                                 "first_exit_status": 0, "attempts": 1}) is True
    # an old record without the field: the final status, as before
    assert _coordinator_outcome({"state": ObjectState.COMPLETE.value, "exit_status": 0}) is True
    assert _coordinator_outcome({"state": ObjectState.COMPLETE.value, "exit_status": 1}) is False


def test_retries_keep_the_first_start_and_the_last_completion():
    """Execution time spans every attempt; a retry is not time spent waiting to start."""
    import itertools
    a = _agent(2)
    j = Job()
    j.job_id = "j1"
    clock = itertools.count(100)
    outcomes = iter([1, 1, 0])

    def run():
        j.mark_started(ts=float(next(clock)))
        j.exit_status = next(outcomes)
        j.mark_completed(ts=float(next(clock)))
    j.execute = run
    a.execute_job(j)
    assert j.attempts == 3
    assert j.started_at_dict[j.level] == 100.0       # first attempt's start
    assert j.completed_at == 105.0                   # last attempt's end
