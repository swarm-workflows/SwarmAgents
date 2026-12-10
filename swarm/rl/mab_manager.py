# MIT License
#
# Copyright (c) 2024 swarm-workflows
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.
#
# Author: Komal Thareja(kthare10@renci.org)
import logging
import threading
import time
from collections import deque
from dataclasses import dataclass, replace
from typing import Callable, Dict, List, Optional, Tuple

import numpy as np

import math

from swarm.rl.bandit import (BanditPolicy, DisjointLinUCBPolicy, EpsilonGreedyPolicy,
                             FixedRulePolicy,
                             LinTSPolicy, LinUCBPolicy, UCB1Policy)
from swarm.rl.context import ContextExtractor, GroupSnapshot


@dataclass
class _PendingSelection:
    """Selection-time state stashed for delayed-reward replay."""
    context: Optional[np.ndarray]
    job_type: Optional[str]
    selected_at: float


class MABManager:
    """Bridges the Multi-Armed Bandit policy with the ResourceAgent hierarchy.

    Each coordinator agent (level >= 1) owns one MABManager.  Arms correspond
    to child-group IDs.  The manager exposes:
      - select_groups(): pick the best child groups for a given job
      - report_outcome(): feed success/failure reward back to the policy
      - save_state() / load_state(): persist to/from Redis

    Contextual mode (``algorithm: linucb``): a ContextExtractor builds one
    feature vector per (job, group) candidate. Because rewards arrive minutes
    after selection via the delegation monitor, the chosen vectors are stashed
    in a pending map keyed by (job_id, group_id) and replayed into
    policy.update() when report_outcome() fires. The manager also maintains
    per-(group, job-type) failure-rate sliding windows that feed the
    grp_type_failure_rate interaction feature — the signal that lets the
    model route job types away from groups that fail them.

    ``group_snapshot_provider``: optional zero-arg callable returning
    {group_id: GroupSnapshot} with load/capacity data (wired by the agent in
    Phase 3). Failure-rate fields are always overwritten from the manager's
    own outcome windows.
    """

    REWARD_SUCCESS = 1.0
    REWARD_FAILURE = -1.0

    def __init__(self, agent_id: int, child_groups: List[int],
                 config: dict, repository, logger: Optional[logging.Logger] = None,
                 group_snapshot_provider: Optional[Callable[[], Dict[int, GroupSnapshot]]] = None,
                 delegation_timeout_s: float = 60.0,
                 outcome_horizon_s: Optional[float] = None):
        self.agent_id = agent_id
        self.child_groups = list(child_groups)
        self.config = config
        self.repository = repository
        self.logger = logger or logging.getLogger(f"mab.{agent_id}")
        self._lock = threading.Lock()
        # The candidates the load guard left the policy for the last decision made on this
        # thread (`pop_eligible`), so a decision record can say what the policy could choose
        # from. Thread-local because the decision record is written on the deciding thread.
        self._eligible_tls = threading.local()
        self._last_persist_time = 0.0
        self._persist_interval = config.get("persist_interval_s", 30.0)
        self._persist_to_redis = config.get("persist_to_redis", False)

        self._snapshot_provider = group_snapshot_provider
        self.delegation_timeout_s = max(delegation_timeout_s, 1e-6)
        # How long a decision's context waits for its outcome. It must outlast the latest an
        # outcome can arrive — `outcome_horizon_s`, the delegation timeout plus the execution
        # grace, after which the monitor itself gives up. It was 2 × the timeout, sized for the
        # reward being paid at SCHEDULING time; since P0-9 it is paid at completion, so any job
        # running past ~2 × timeout lost its context first: the model update was skipped while
        # the arm's counters still moved, and the per-type failure window — the C1 feature —
        # trained on short jobs only (code review 2026-10-05 §22).
        horizon = float(outcome_horizon_s) if outcome_horizon_s else 0.0
        # The span shaped rewards are normalised over: the whole outcome horizon when the agent
        # supplies it. `latency_s` runs from delegation to COMPLETION (P0-9), so dividing by the
        # selection timeout scored every successful job that ran past it as 0 — counted as a
        # failure by ArmStats — and the arm statistics measured job length, not group quality
        # (code review 2026-10-05 §29).
        self._shaping_span_s = horizon if horizon > 0 else self.delegation_timeout_s
        self._pending_ttl_s = config.get(
            "pending_ttl_s", max(2 * delegation_timeout_s, horizon + delegation_timeout_s))

        reward_cfg = config.get("reward", {})
        self._reward_shaped = reward_cfg.get("shaped", False)
        self._reward_exit_failure = reward_cfg.get("exit_failure", -0.5)
        self._reward_timeout = reward_cfg.get("timeout", -1.0)
        self._reward_non_winner = reward_cfg.get("non_winner", None)

        # `mab.load_slack` (see `_load_eligible`); 0, the one default, leaves every capable
        # group eligible exactly as before.
        self._load_slack = float(config.get("load_slack", 0) or 0)
        if self._load_slack < 0:
            raise ValueError(f"mab.load_slack must be >= 0, got {config.get('load_slack')!r}")
        self.load_guard_decisions = 0
        self.load_guard_narrowed = 0

        self.extractor: Optional[ContextExtractor] = None
        self.policy = self._create_policy(config)

        # Delayed-reward replay: job_id -> {group_id: _PendingSelection}
        self._pending: Dict[str, Dict[int, _PendingSelection]] = {}
        # Outcome sliding windows (1.0 = failure): per group and per (group, type).
        # Delegation timeouts are deliberately EXCLUDED — they are liveness
        # signals, not job-type fit, and they poisoned the windows after a
        # group outage (Scenario C). They feed the time-decayed score below.
        window_len = int(config.get("context", {}).get("failure_window", 20))
        self._window_len = max(window_len, 1)
        self._group_windows: Dict[int, deque] = {}
        self._type_windows: Dict[Tuple[int, str], deque] = {}
        # Time-decayed timeout score per group: (decayed_count, last_ts).
        # Decays with wall-clock time even when the arm is never tried, so a
        # recovered group sheds its outage history on its own.
        self._timeout_decay_s = float(
            config.get("context", {}).get("timeout_decay_s", 120.0))
        self._timeout_scores: Dict[int, Tuple[float, float]] = {}

        # Ensure all child groups are registered as arms
        for group_id in self.child_groups:
            self.policy.ensure_arm(group_id)

        self.logger.info(
            f"MABManager initialised for agent {agent_id} with "
            f"{len(child_groups)} arms (groups: {child_groups}), "
            f"algorithm: {config.get('algorithm', 'epsilon_greedy')}"
            + (f", context dim {self.extractor.dim} "
               f"(schema {self.extractor.schema_version})"
               if self.extractor else "")
        )

    #: Every algorithm `_create_policy` implements. Anything else is refused: it used to fall
    #: through to epsilon-greedy while `get_stats` reported the configured name, so a run
    #: configured `LinUCB` (the spelling CLAUDE.md used) ran epsilon-greedy under the LinUCB
    #: label (code review 2026-10-05 §30). Matched case-insensitively for that reason.
    ALGORITHMS = ("epsilon_greedy", "ucb1", "linucb", "lin_ts", "rule")
    #: `mab.rule.failure`: which recent failure rate the fixed rule penalizes, the group's rate
    #: for the job's type or its rate over all jobs.
    RULE_FAILURE = {"type": "grp_type_failure_rate", "group": "grp_failure_rate"}
    #: `mab.linucb.model`: one ridge model shared by every arm (the original design) or one per
    #: arm. Unknown values raise, like `algorithm`; `shared` is the one default.
    LINUCB_MODELS = ("shared", "disjoint")
    LINUCB_MODEL_DEFAULT = "shared"

    def _create_policy(self, config: dict) -> BanditPolicy:
        algorithm = str(config.get("algorithm", "epsilon_greedy")).strip().lower()
        if algorithm not in self.ALGORITHMS:
            raise ValueError(f"mab.algorithm {config.get('algorithm')!r} is not one of "
                             f"{', '.join(self.ALGORITHMS)}")
        config["algorithm"] = algorithm
        step_size = config.get("step_size", None)
        if algorithm == "rule":
            # Not a learner, but contextual: it needs the same context vectors and the failure
            # windows that only a contextual manager maintains.
            self.extractor = ContextExtractor(config.get("context", {}))
            rule_cfg = config.get("rule", {}) or {}
            failure = str(rule_cfg.get("failure", "type")).strip().lower()
            if failure not in self.RULE_FAILURE:
                raise ValueError(f"mab.rule.failure {rule_cfg.get('failure')!r} is not one of "
                                 f"{', '.join(self.RULE_FAILURE)}")
            names = self.extractor.feature_names
            return FixedRulePolicy(
                idx_inflight=names.index("grp_inflight"),
                idx_failure=names.index(self.RULE_FAILURE[failure]),
                failure_weight=rule_cfg.get("failure_weight", 1.0),
            )
        if algorithm in ("linucb", "lin_ts"):
            self.extractor = ContextExtractor(config.get("context", {}))
            linucb_cfg = config.get("linucb", {})
            if algorithm == "lin_ts":
                return LinTSPolicy(
                    ts_variance=linucb_cfg.get("ts_variance", 0.25),
                    discount=linucb_cfg.get("discount", 0.995),
                    dim=self.extractor.dim,
                    schema_version=self.extractor.schema_version,
                )
            model = str(linucb_cfg.get("model", self.LINUCB_MODEL_DEFAULT)).strip().lower()
            if model not in self.LINUCB_MODELS:
                raise ValueError(f"mab.linucb.model {linucb_cfg.get('model')!r} is not one of "
                                 f"{', '.join(self.LINUCB_MODELS)}")
            cls = DisjointLinUCBPolicy if model == "disjoint" else LinUCBPolicy
            return cls(
                alpha=linucb_cfg.get("alpha", 1.0),
                discount=linucb_cfg.get("discount", 0.995),
                dim=self.extractor.dim,
                schema_version=self.extractor.schema_version,
            )
        if algorithm == "ucb1":
            return UCB1Policy(
                # One default: the policy's own (√2). The manager used to fall back to 1.41.
                exploration_weight=config.get("exploration_weight",
                                              UCB1Policy.DEFAULT_EXPLORATION_WEIGHT),
                step_size=step_size,
            )
        # default: epsilon-greedy
        return EpsilonGreedyPolicy(
            epsilon=config.get("epsilon", 0.1),
            epsilon_decay=config.get("epsilon_decay", 0.995),
            epsilon_min=config.get("epsilon_min", 0.01),
            step_size=step_size,
        )

    @property
    def contextual(self) -> bool:
        return self.extractor is not None

    @staticmethod
    def _window_rate(window: Optional[deque]) -> float:
        if not window:
            return 0.0
        return sum(window) / len(window)

    def _timeout_rate(self, group_id: int, now: float) -> float:
        """Time-decayed timeout signal in [0, 1]; fades without new trials."""
        entry = self._timeout_scores.get(group_id)
        if entry is None:
            return 0.0
        score, ts = entry
        decayed = score * math.exp(-(now - ts) / self._timeout_decay_s)
        return min(1.0, decayed / 3.0)  # ~3 recent timeouts saturate the signal

    def _record_timeout(self, group_id: int, now: float):
        score, ts = self._timeout_scores.get(group_id, (0.0, now))
        decayed = score * math.exp(-(now - ts) / self._timeout_decay_s)
        self._timeout_scores[group_id] = (decayed + 1.0, now)

    def _pending_inflight(self) -> Dict[int, int]:
        counts: Dict[int, int] = {}
        for entries in self._pending.values():
            for g in entries:
                counts[g] = counts.get(g, 0) + 1
        return counts

    def _build_snapshots(self, group_ids: List[int]) -> Dict[int, GroupSnapshot]:
        """Provider load data merged with manager-owned outcome signals."""
        base: Dict[int, GroupSnapshot] = {}
        if self._snapshot_provider is not None:
            try:
                base = self._snapshot_provider() or {}
            except Exception as e:
                self.logger.warning(f"Group snapshot provider failed: {e}")

        now = time.monotonic()
        # The agent's delegated-jobs dict undercounts during reassignment
        # churn (timeout handling removes entries) — take the max with the
        # bandit's own unresolved selections (Scenario C fix).
        pending = self._pending_inflight()
        default = GroupSnapshot()
        snapshots = {}
        for g in group_ids:
            snap = base.get(g, default)
            snapshots[g] = replace(
                snap,
                inflight=max(snap.inflight, pending.get(g, 0)),
                failure_rate=self._window_rate(self._group_windows.get(g)),
                type_failure_rates={
                    t: self._window_rate(w)
                    for (gg, t), w in self._type_windows.items() if gg == g
                },
                timeout_rate=self._timeout_rate(g, now),
            )
        return snapshots

    def snapshots_for(self, group_ids: List[int]) -> Dict[int, GroupSnapshot]:
        """Merged per-group view: the agent's live load data plus this manager's own
        failure/timeout history. Public because the bandit is not the only delegation policy —
        the LLM delegator (P0-1) needs the *same* group summary the bandit would have seen, or
        the two arms of E4 are not comparing the same information."""
        with self._lock:
            return self._build_snapshots(list(group_ids))

    def record_external_selection(self, job, groups: List[int],
                                  snapshots: Optional[Dict[int, GroupSnapshot]] = None) -> None:
        """Record a selection made by something other than this policy, so its outcome still
        lands on the right arm with the right context.

        With ``delegation.policy: llm`` the coordinator delegates without calling
        ``select_groups``, but the delegation monitor still reports outcomes to
        ``report_outcome`` — the arm counters move either way. Without this the contextual
        model would be updated with ``context=None`` (silently skipped) while the arm's pull
        and reward counts kept climbing, so the bandit's own statistics would describe a run it
        did not steer. Recording the context keeps those statistics honest and is what P0-2's
        ``bandit_gated_llm`` mode will reward against."""
        if not groups:
            return
        job_id = getattr(job, "job_id", None)
        if job_id is None or not self.contextual:
            return
        now = time.monotonic()
        with self._lock:
            self._sweep_pending(now)
            # Prefer the caller's snapshots: they are the state the *decision* was made on. An
            # LLM call takes seconds, so rebuilding here would record the world as it looked
            # after the choice, and the model would be trained on a context nobody acted from.
            snaps = snapshots if snapshots is not None else self._build_snapshots(list(groups))
            contexts = self.extractor.build(job, list(groups), snaps)
            entries = self._pending.setdefault(job_id, {})
            for g in groups:
                self.policy.ensure_arm(g)
                entries[g] = _PendingSelection(
                    context=contexts.get(g),
                    job_type=getattr(job, "job_type", None),
                    selected_at=now,
                )

    def _sweep_pending(self, now: float):
        """Drop pending selections whose reward never arrived (lost jobs,
        lost leadership) so the map cannot grow without bound."""
        expired_jobs = []
        for job_id, entries in self._pending.items():
            stale = [g for g, e in entries.items()
                     if now - e.selected_at > self._pending_ttl_s]
            for g in stale:
                del entries[g]
            if not entries:
                expired_jobs.append(job_id)
        for job_id in expired_jobs:
            del self._pending[job_id]

    def select_groups(self, capable_groups: List[int], job=None,
                      top_k: int = 1,
                      snapshots: Optional[Dict[int, GroupSnapshot]] = None) -> List[int]:
        """Use the bandit policy to pick *top_k* groups from *capable_groups*.

        If top_k >= len(capable_groups), all capable groups are returned
        (equivalent to the pre-MAB behaviour), but selection context is still
        recorded so their outcomes train the contextual model.

        *snapshots*, when given, are used instead of building a fresh view. The caller
        instruments the age of that view at the moment of the decision (P0-4), so rebuilding
        here would train the model on one view and report the age of another.
        """
        if not capable_groups:
            return []

        job_id = getattr(job, "job_id", None)
        job_type = getattr(job, "job_type", None)
        now = time.monotonic()

        with self._lock:
            self._sweep_pending(now)

            contexts = None
            snaps = None
            if (self.contextual and job is not None) or (
                    self._load_slack > 0 and top_k < len(capable_groups)):
                snaps = (snapshots if snapshots is not None
                         else self._build_snapshots(capable_groups))
            if self.contextual and job is not None:
                contexts = self.extractor.build(job, capable_groups, snaps)

            if top_k >= len(capable_groups):
                selected = list(capable_groups)
                self._eligible_tls.eligible = list(capable_groups)
            else:
                eligible = self._load_eligible(capable_groups, top_k, snaps)
                self._eligible_tls.eligible = list(eligible)
                selected = self.policy.select_top_k(
                    eligible, top_k,
                    context={g: contexts[g] for g in eligible} if contexts else None)

            if self.contextual and job_id is not None:
                entries = self._pending.setdefault(job_id, {})
                for g in selected:
                    entries[g] = _PendingSelection(
                        context=contexts[g] if contexts else None,
                        job_type=job_type,
                        selected_at=now,
                    )

            self.logger.debug(
                f"MAB selected groups {selected} from capable {capable_groups} "
                f"(job={job_id})"
            )
            return selected

    def pop_eligible(self) -> Optional[List[int]]:
        """The candidates the policy was allowed to choose from in the last `select` on this
        thread, then forgotten; None if no bandit decision was made since the last pop."""
        eligible = getattr(self._eligible_tls, "eligible", None)
        self._eligible_tls.eligible = None
        return eligible

    def _load_eligible(self, capable_groups: List[int], top_k: int,
                       snaps: Optional[Dict[int, GroupSnapshot]]) -> List[int]:
        """The candidates the policy may choose from under `mab.load_slack`: groups whose
        in-flight count is within the slack of the least-loaded candidate (0 = off, all).

        A load guard outside the learner, because the reward cannot carry load in time: a
        queued job's latency reaches the model only when it finishes, after the burst that
        queued it has been routed. Offline (real LinUCB, 1,300-job burst over 3 equal groups)
        it brought p95 latency from ~1,700 s (shared, binary) or ~850 s (disjoint) to ~520 s,
        the least-loaded figure; inside the slack the policy still chooses. Relative to the
        least-loaded group, never an absolute capacity: a "has free slots" rule stops filtering
        once every group is past its slots, which is exactly when the herding resumes.
        Always at least `top_k` groups, filled by load."""
        if self._load_slack <= 0 or not snaps:
            return list(capable_groups)
        load = {g: (snaps[g].inflight if g in snaps else 0) for g in capable_groups}
        floor = min(load.values())
        eligible = [g for g in capable_groups if load[g] <= floor + self._load_slack]
        if len(eligible) < top_k:
            rest = sorted((g for g in capable_groups if g not in eligible), key=lambda g: load[g])
            eligible += rest[:top_k - len(eligible)]
        if len(eligible) < len(capable_groups):
            self.load_guard_narrowed += 1
        self.load_guard_decisions += 1
        return eligible

    def _shape_reward(self, success: bool, latency_s: Optional[float],
                      timed_out: bool) -> float:
        if not self._reward_shaped:
            return self.REWARD_SUCCESS if success else self.REWARD_FAILURE
        if success:
            if latency_s is None:
                return self.REWARD_SUCCESS
            return 1.0 - min(1.0, max(0.0, latency_s) / self._shaping_span_s)
        return self._reward_timeout if timed_out else self._reward_exit_failure

    def report_outcome(self, group_id: int, job_id: str, success: bool,
                       latency_s: Optional[float] = None,
                       timed_out: bool = False) -> float:
        """Feed a reward signal back to the bandit for *group_id*; returns
        the (possibly shaped) reward applied so callers can record it.

        *latency_s* (delegation-to-completion) sharpens the reward when
        ``reward.shaped`` is on; *timed_out* distinguishes delegation
        timeouts from non-zero exit status.

        A *success* is terminal for the job: pending entries for other groups
        selected for the same job are resolved too (``reward.non_winner``,
        default: dropped with no update). A failure resolves only *group_id*'s
        entry — on a multi-group timeout the agent reports each group
        separately so every one is updated with its own context.
        """
        reward = self._shape_reward(success, latency_s, timed_out)

        with self._lock:
            job_entries = self._pending.get(job_id, {})
            entry = job_entries.pop(group_id, None)
            siblings = self._pending.pop(job_id, {}) if success or not job_entries else {}

            self.policy.update(group_id, reward,
                               context=entry.context if entry else None)

            if self.contextual:
                if timed_out and not success:
                    # Liveness signal, not job-type fit: feed the time-decayed
                    # timeout score and keep the failure windows clean
                    # (Scenario C poisoned-window fix).
                    self._record_timeout(group_id, time.monotonic())
                else:
                    outcome = 0.0 if success else 1.0
                    self._group_windows.setdefault(
                        group_id, deque(maxlen=self._window_len)).append(outcome)
                    job_type = entry.job_type if entry else None
                    if job_type is not None:
                        self._type_windows.setdefault(
                            (group_id, job_type),
                            deque(maxlen=self._window_len)).append(outcome)

                if success and self._reward_non_winner is not None:
                    for g, e in siblings.items():
                        self.policy.update(g, self._reward_non_winner,
                                           context=e.context)

            q_value = self.policy.arms[group_id].q_value

        self.logger.debug(
            f"MAB update: group={group_id}, job={job_id}, "
            f"success={success}, reward={reward:.3f}, "
            f"q_value={q_value:.3f}"
        )

        # Periodic persistence
        if self._persist_to_redis:
            now = time.monotonic()
            if now - self._last_persist_time >= self._persist_interval:
                self.save_state()
                self._last_persist_time = now

        return reward

    def _redis_key(self) -> str:
        return f"mab:{self.agent_id}"

    def save_state(self):
        """Persist bandit state to Redis."""
        if not self._persist_to_redis or self.repository is None:
            return
        try:
            with self._lock:
                state = self.policy.get_state()
            self.repository.save(obj=state, key=self._redis_key())
            self.logger.debug(f"MAB state persisted to Redis key {self._redis_key()}")
        except Exception as e:
            self.logger.warning(f"Failed to persist MAB state: {e}")

    def load_state(self):
        """Load bandit state from Redis if available.

        For LinUCB, the policy itself discards state whose schema version or
        dimension does not match the current ContextExtractor layout.
        """
        if not self._persist_to_redis or self.repository is None:
            return
        try:
            state = self.repository.get(key=self._redis_key())
            if state:
                with self._lock:
                    self.policy.load_state(state)
                self.logger.info(f"MAB state loaded from Redis key {self._redis_key()}")
        except Exception as e:
            self.logger.warning(f"Failed to load MAB state: {e}")

    def get_stats(self) -> dict:
        """Return arm statistics for metrics/logging."""
        with self._lock:
            stats = {
                "algorithm": self.config.get("algorithm", "epsilon_greedy"),
                # `mab.load_slack`: decisions the guard saw, and how many it narrowed.
                "load_slack": self._load_slack,
                "load_guard_decisions": self.load_guard_decisions,
                "load_guard_narrowed": self.load_guard_narrowed,
                "arms": {
                    arm_id: arm.to_dict()
                    for arm_id, arm in self.policy.arms.items()
                },
                "policy_state": self.policy.get_state(),
            }
            if self.contextual:
                theta = getattr(self.policy, "theta", None)  # the fixed rule has no model
                stats["context"] = {
                    "schema_version": self.extractor.schema_version,
                    "feature_names": self.extractor.feature_names,
                    "theta": theta.tolist() if theta is not None else None,
                    "pending_selections": sum(
                        len(v) for v in self._pending.values()),
                    "group_failure_rates": {
                        g: self._window_rate(w)
                        for g, w in self._group_windows.items()
                    },
                    "type_failure_rates": {
                        f"{g}:{t}": self._window_rate(w)
                        for (g, t), w in self._type_windows.items()
                    },
                    "timeout_rates": {
                        g: self._timeout_rate(g, time.monotonic())
                        for g in self._timeout_scores
                    },
                }
            return stats
