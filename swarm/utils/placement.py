"""Agent-to-host placement, shared by generate_configs.py (which writes each agent's advertised
`grpc.host`) and run_test.py (which launches the agent there). One function decides both, and
the generator records its answer in `<config_dir>/placement.json`, so the two cannot disagree.

Modes
-----
``block`` (default, the historical layout): agent ``id`` on host ``(id - 1) // agents_per_host``.
Ids run Level 0, then Level 1, then Level 2, so a hierarchical fleet's coordinators sit on the
LAST few hosts, packed ``agents_per_host`` to a host. At Hier-990 that put all 22 top-tier
coordinators on two VMs, each also carrying the tier below.

``spread-coordinators``: every coordinator (level >= 1) gets a host of its own while hosts
last, top tier first, and the leaves fill the remaining slots in id order. The host count is the
same as ``block`` (``ceil(n / agents_per_host)``); a leaf group stays on consecutive hosts.
"""
from __future__ import annotations

import json
import math
import os
from typing import Dict, Mapping, Optional

PLACEMENT_FILE = "placement.json"
MODES = ("block", "spread-coordinators")


def host_count(num_agents: int, agents_per_host: int) -> int:
    return math.ceil(num_agents / max(1, int(agents_per_host)))


def compute(levels: Mapping[int, int], agents_per_host: int,
            mode: str = "block") -> Dict[int, int]:
    """Map every agent id in `levels` (id -> topology level) to a host index."""
    if mode not in MODES:
        raise ValueError(f"unknown placement mode {mode!r}; expected one of {MODES}")
    aph = max(1, int(agents_per_host))
    ids = sorted(levels)
    if mode == "block":
        return {a: (a - 1) // aph for a in ids}

    hosts = host_count(len(ids), aph)
    free = [aph] * hosts
    out: Dict[int, int] = {}
    coords = sorted((a for a in ids if int(levels[a] or 0) >= 1),
                    key=lambda a: (-int(levels[a]), a))
    # Coordinators round-robin, one per host per pass, top tier first.
    h = 0
    for a in coords:
        while free[h % hosts] == 0:
            h += 1
        out[a] = h % hosts
        free[h % hosts] -= 1
        h += 1
    # Leaves fill what is left, in id order, host by host.
    h = 0
    for a in ids:
        if a in out:
            continue
        while free[h] == 0:
            h += 1
        out[a] = h
        free[h] -= 1
    return out


def save(config_dir: str, mapping: Mapping[int, int], mode: str, agents_per_host: int) -> str:
    path = os.path.join(config_dir, PLACEMENT_FILE)
    with open(path, "w") as f:
        json.dump({"mode": mode, "agents_per_host": int(agents_per_host),
                   "hosts": {str(a): int(h) for a, h in sorted(mapping.items())}}, f, indent=1)
    return path


def load(config_dir: str) -> Optional[dict]:
    """The recorded placement, or None for a config dir generated before this file existed
    (which used ``block``)."""
    path = os.path.join(config_dir, PLACEMENT_FILE)
    try:
        with open(path) as f:
            data = json.load(f)
    except FileNotFoundError:
        return None
    data["hosts"] = {int(a): int(h) for a, h in data.get("hosts", {}).items()}
    return data
