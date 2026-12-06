"""Per-tier Snow parameters (2026-12-06).

`consensus.snow.beta_full_coverage`: a decision whose every round queried ALL live peers
(a group of k+1 agents or fewer) commits after that many consecutive rounds instead of
`beta`. `consensus.snow_tiers`: per-tier overrides of any `consensus.snow` key.
"""
import os
import sys

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
sys.path.insert(0, os.path.join(REPO, "tests"))

from swarm.consensus.messages.proposal_info import ProposalInfo  # noqa: E402
from swarm.consensus.messages.snow_response import SnowResponse  # noqa: E402
from test_snow import _make_engine, _latest_query_item, _batches_with_query  # noqa: E402


def _engine(peers, k, beta, beta_full_coverage):
    eng, host, transport, cas = _make_engine(peers=peers, k=k, beta=beta)
    eng.beta_full_coverage = beta_full_coverage
    eng.propose([ProposalInfo(p_id="p-1", object_id="job-1", cost=1.0, agent_id="1")])
    return eng, host, transport, cas


def _round(eng, transport):
    """One round in which every queried peer backs the initiator (agent 1)."""
    eng._tick(now=0.0)                                  # sends the round's queries
    q = _latest_query_item(transport, "job-1")
    for dest, _m in _batches_with_query(transport, q["query_id"]):
        eng.on_snow_response(SnowResponse(source=dest, query_id=q["query_id"], job_id="job-1",
                                          preferred_agent=1, cost=1.0, already_decided=False))
    eng._tick(now=0.0)                                  # evaluates it


class TestFullCoverageBeta:
    def test_a_group_the_sample_covers_commits_at_beta_full_coverage(self):
        eng, host, transport, cas = _engine(peers=(2, 3, 4), k=3, beta=4, beta_full_coverage=1)
        _round(eng, transport)
        assert cas.get("job-1") == 1
        assert eng.full_coverage_commits == 1

    def test_a_sampled_group_still_needs_beta(self):
        eng, host, transport, cas = _engine(peers=(2, 3, 4, 5, 6), k=3, beta=2,
                                            beta_full_coverage=1)
        _round(eng, transport)
        assert cas.get("job-1") is None                 # one round is not enough when sampled
        _round(eng, transport)
        assert cas.get("job-1") == 1
        assert eng.full_coverage_commits == 0

    def test_off_by_default(self):
        eng, host, transport, cas = _engine(peers=(2, 3, 4), k=3, beta=2, beta_full_coverage=0)
        _round(eng, transport)
        assert cas.get("job-1") is None
        _round(eng, transport)
        assert cas.get("job-1") == 1
        assert eng.full_coverage_commits == 0

    def test_one_sampled_round_makes_the_decision_need_beta(self):
        # Membership shrinks mid-decision: the first round sampled 3 of 5, the rest cover all.
        eng, host, transport, cas = _engine(peers=(2, 3, 4, 5, 6), k=3, beta=3,
                                            beta_full_coverage=1)
        _round(eng, transport)
        host._peers[:] = [2, 3]
        _round(eng, transport)
        assert cas.get("job-1") is None                 # still held to beta=3
        _round(eng, transport)
        assert cas.get("job-1") == 1

    def test_constructor_and_defaults(self):
        from swarm.consensus.gossip_engine import SNOW_DEFAULTS, GossipConsensusEngine
        from unittest.mock import MagicMock
        assert SNOW_DEFAULTS["beta_full_coverage"] == 0
        eng = GossipConsensusEngine(agent_id=1, host=MagicMock(), transport=MagicMock(),
                                    router=MagicMock(), beta_full_coverage=-2)
        assert eng.beta_full_coverage == 0
        assert "full_coverage_commits" in eng.consensus_stats()


class TestResolveSnowConfig:
    from swarm.agents.resource_agent import resolve_snow_config as _r
    resolve = staticmethod(_r)

    CFG = {"snow": {"k": 10, "beta": 6, "alpha": 0.7},
           "snow_tiers": {"level0": {"beta_full_coverage": 3},
                          "coordinator": {"beta_full_coverage": 2, "beta": 8},
                          "level2": {"beta": 9}}}

    def test_no_tiers_is_the_snow_block(self):
        assert self.resolve({"snow": {"k": 10}}, 0) == {"k": 10}
        assert self.resolve({}, 1) == {}

    def test_leaf_gets_level0(self):
        c = self.resolve(self.CFG, 0)
        assert c == {"k": 10, "beta": 6, "alpha": 0.7, "beta_full_coverage": 3}

    def test_coordinator_levels_get_coordinator_then_their_own_level(self):
        assert self.resolve(self.CFG, 1)["beta"] == 8
        c2 = self.resolve(self.CFG, 2)
        assert c2["beta"] == 9 and c2["beta_full_coverage"] == 2

    def test_the_snow_block_is_not_mutated(self):
        self.resolve(self.CFG, 1)
        assert self.CFG["snow"] == {"k": 10, "beta": 6, "alpha": 0.7}

    def test_unknown_key_is_refused(self):
        with pytest.raises(ValueError, match="unknown key"):
            self.resolve({"snow": {}, "snow_tiers": {"level0": {"betta": 3}}}, 0)

    def test_unknown_tier_is_refused(self):
        with pytest.raises(ValueError, match="expected level0"):
            self.resolve({"snow": {}, "snow_tiers": {"leaves": {"beta": 3}}}, 0)

    def test_the_agent_passes_the_new_key_to_the_engine(self):
        src = open(os.path.join(REPO, "swarm/agents/resource_agent.py")).read()
        assert "resolve_snow_config(consensus_cfg, int(self.topology.level))" in src
        assert 'beta_full_coverage=int(snow_get("beta_full_coverage") or 0)' in src


class TestDroppedQueries:
    def test_a_round_whose_queries_were_partly_dropped_is_not_full_coverage(self):
        eng, host, transport, cas = _engine(peers=(2, 3, 4), k=3, beta=2, beta_full_coverage=1)
        real = eng._safe_send
        eng._safe_send = lambda dest, payload: False if dest == 4 else real(dest, payload)
        _round(eng, transport)                          # peers 2 and 3 answer; 4 never asked
        assert cas.get("job-1") is None                 # held to beta=2, not committed at 1
        assert eng._states["job-1"].full_coverage is False
        eng._safe_send = real
        _round(eng, transport)
        assert cas.get("job-1") == 1
        assert eng.full_coverage_commits == 0

    def test_a_round_that_never_left_does_not_spoil_coverage(self):
        eng, host, transport, cas = _engine(peers=(2, 3, 4), k=3, beta=2, beta_full_coverage=1)
        real = eng._safe_send
        eng._safe_send = lambda dest, payload: False     # pool saturated: nothing dispatched
        eng._tick(now=0.0)
        assert eng._states["job-1"].full_coverage is True
        eng._safe_send = real
        eng._states["job-1"].round_deadline = 0.0        # past the backoff
        _round(eng, transport)
        assert cas.get("job-1") == 1 and eng.full_coverage_commits == 1
