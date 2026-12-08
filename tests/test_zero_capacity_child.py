"""A coordinator whose first child reports all-zero capacities must still build its info.

`Capacities.to_dict()` returns None when every field is zero, which is what a
coordinator child reports before its own children have registered (start-up) and
after they have stopped (shutdown). `_generate_agent_info` used
`Capacities(**child.capacities.to_dict())` for the first child, which raised TypeError:
in the first Hier-990 run 9 of 22 top-tier coordinators failed their periodic update
for the first seconds after launch, and agent 990 failed in shutdown and never wrote
its metrics (metrics_shortfall, 8 Dec 2026).
"""
import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from swarm.agents.resource_agent import ResourceAgent  # noqa: E402
from swarm.models.agent_info import AgentInfo  # noqa: E402
from swarm.models.capacities import Capacities  # noqa: E402


def _child(agent_id, caps):
    return AgentInfo(agent_id=agent_id, capacities=caps, group=0, level=1)


class _Coord(ResourceAgent):
    grpc_host = "h"
    grpc_port = 1
    agent_id = 990
    site = None


def _coordinator(children):
    agent = object.__new__(_Coord)
    agent.topology = SimpleNamespace(children=[1], group=0, level=2)
    agent.children = {c.agent_id: c for c in children}
    agent._get_active_child_groups = lambda: []
    agent.compute_backlog = lambda: Capacities()
    agent.resource_usage_score = lambda alloc, total: 0.0
    agent.compute_proposed_load = lambda: 0.0
    agent.metrics = MagicMock()
    return agent


def test_zero_capacity_dict_is_none():
    assert Capacities().to_dict() is None


def test_first_child_with_zero_capacities_does_not_raise():
    agent = _coordinator([_child(1, Capacities()), _child(2, Capacities(core=8, ram=32))])
    info = ResourceAgent._generate_agent_info(agent)
    assert info.max_child_capacity.core == 8
    assert info.max_child_capacity.ram == 32


def test_all_children_zero():
    agent = _coordinator([_child(1, Capacities()), _child(2, Capacities())])
    info = ResourceAgent._generate_agent_info(agent)
    assert info.max_child_capacity.core == 0
