"""swarm/utils/placement.py: agent-to-host layout shared by generate_configs.py and run_test.py."""
import os
import sys
from collections import Counter
from types import SimpleNamespace

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from swarm.utils import placement  # noqa: E402


def _hier990():
    """Hier-990 G=1 shape: ids 1..880 leaves, 881..968 Level-1 (88), 969..990 Level-2 (22)."""
    levels = {a: 0 for a in range(1, 881)}
    levels.update({a: 1 for a in range(881, 969)})
    levels.update({a: 2 for a in range(969, 991)})
    return levels


class TestCompute:
    def test_block_is_the_old_arithmetic(self):
        levels = _hier990()
        m = placement.compute(levels, 11, "block")
        assert all(m[a] == (a - 1) // 11 for a in levels)

    def test_block_packs_the_top_tier_on_two_hosts(self):
        m = placement.compute(_hier990(), 11, "block")
        assert {m[a] for a in range(969, 991)} == {88, 89}   # (969-1)//11 .. (990-1)//11

    def test_spread_gives_every_coordinator_its_own_host(self):
        levels = _hier990()
        m = placement.compute(levels, 8, "spread-coordinators")
        coord_hosts = [m[a] for a, l in levels.items() if l >= 1]
        assert len(coord_hosts) == 110 and len(set(coord_hosts)) == 110
        assert sorted(m[a] for a in range(969, 991)) == list(range(22))   # top tier first

    def test_spread_uses_the_same_hosts_and_never_overfills(self):
        levels = _hier990()
        for aph in (8, 9, 11):
            m = placement.compute(levels, aph, "spread-coordinators")
            load = Counter(m.values())
            assert max(load.values()) <= aph
            assert set(load) == set(range(placement.host_count(990, aph)))
            assert len(m) == 990

    def test_spread_wraps_when_coordinators_outnumber_hosts(self):
        levels = {a: 0 for a in range(1, 5)}
        levels.update({a: 1 for a in range(5, 11)})       # 6 coordinators, 10 agents, aph 5
        m = placement.compute(levels, 5, "spread-coordinators")
        assert max(Counter(m.values()).values()) <= 5
        assert sorted(Counter(m[a] for a in range(5, 11)).values()) == [3, 3]

    def test_leaves_stay_in_id_order(self):
        m = placement.compute(_hier990(), 8, "spread-coordinators")
        leaf_hosts = [m[a] for a in range(1, 881)]
        assert leaf_hosts == sorted(leaf_hosts)

    def test_a_flat_fleet_is_block_either_way(self):
        levels = {a: 0 for a in range(1, 31)}
        assert placement.compute(levels, 3, "spread-coordinators") == \
            placement.compute(levels, 3, "block")

    def test_unknown_mode_refused(self):
        with pytest.raises(ValueError):
            placement.compute({1: 0}, 1, "random")


class TestFile:
    def test_round_trip(self, tmp_path):
        m = placement.compute(_hier990(), 8, "spread-coordinators")
        placement.save(str(tmp_path), m, "spread-coordinators", 8)
        data = placement.load(str(tmp_path))
        assert data["mode"] == "spread-coordinators" and data["agents_per_host"] == 8
        assert data["hosts"] == m

    def test_missing_file_is_none(self, tmp_path):
        assert placement.load(str(tmp_path)) is None


class TestRunTest:
    def _args(self, cfg_dir, aph):
        return SimpleNamespace(config_dir=str(cfg_dir), agents_per_host=aph)

    def test_launcher_follows_the_recorded_placement(self, tmp_path):
        import run_test
        m = placement.compute(_hier990(), 8, "spread-coordinators")
        placement.save(str(tmp_path), m, "spread-coordinators", 8)
        hosts = [f"h{i}" for i in range(124)]
        args = self._args(tmp_path, 8)
        assert run_test.placement_host(990, args, hosts) == hosts[m[990]]
        assert run_test.placement_host(1, args, hosts) == hosts[m[1]]

    def test_no_file_is_block(self, tmp_path):
        import run_test
        hosts = [f"h{i}" for i in range(10)]
        assert run_test.placement_host(7, self._args(tmp_path, 3), hosts) == "h2"

    def test_a_different_agents_per_host_is_refused(self, tmp_path):
        import run_test
        placement.save(str(tmp_path), {1: 0}, "block", 8)
        with pytest.raises(SystemExit, match="agents-per-host"):
            run_test.placement_host(1, self._args(tmp_path, 11), ["h0"])

    def test_group_outage_follows_the_recorded_placement(self, tmp_path):
        import group_outage
        placement.save(str(tmp_path), {1: 4, 2: 0}, "spread-coordinators", 2)
        hosts = [f"h{i}" for i in range(5)]
        assert group_outage.place({1: "resource", 2: "resource"}, hosts, 2, str(tmp_path)) == \
            {1: "h4", 2: "h0"}
        assert group_outage.place({1: "resource"}, hosts, 2) == {1: "h0"}


class TestGenerator:
    def test_configs_advertise_the_recorded_host(self, tmp_path):
        """Two-level Hier-90 (81 leaves + 9 coordinators), 3 per host, spread."""
        import subprocess
        import yaml
        hosts = tmp_path / "hosts.txt"
        hosts.write_text("\n".join(f"host-{i}" for i in range(30)) + "\n")
        out = tmp_path / "cfg"
        r = subprocess.run([sys.executable, "generate_configs.py", "90", "1",
                            "config_swarm_multi.yml", str(out), "hierarchical", "localhost",
                            "100", "--agent-hosts-file", str(hosts), "--agents-per-host", "3",
                            "--placement", "spread-coordinators", "--skip-jobs"],
                           cwd=REPO, capture_output=True, text=True)
        assert r.returncode == 0, r.stderr[-2000:]
        data = placement.load(str(out))
        assert data["mode"] == "spread-coordinators"
        coord_hosts, n_coords = set(), 0
        for a in range(1, 91):
            cfg = yaml.safe_load((out / f"config_swarm_multi_{a}.yml").read_text())
            assert cfg["grpc"]["host"] == f"host-{data['hosts'][a]}"
            if cfg["topology"]["level"] >= 1:
                coord_hosts.add(data["hosts"][a])
                n_coords += 1
        assert n_coords >= 2 and len(coord_hosts) == n_coords     # one host each
