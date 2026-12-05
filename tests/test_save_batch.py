"""`Repository.save_batch`: one atomic round trip for a delegation's tier record and child
copies (2026-12-04). It must leave the store exactly as the same `save` calls would, including
the per-state index, and the agent must route delegation through it unless the flag is off."""
import json
import os

import fakeredis

from swarm.database.repository import Repository

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _pair():
    a = Repository(redis_client=fakeredis.FakeStrictRedis(decode_responses=True))
    b = Repository(redis_client=fakeredis.FakeStrictRedis(decode_responses=True))
    return a, b


def _dump(repo):
    r = repo.redis
    out = {}
    for k in sorted(r.keys("*")):
        t = r.type(k)
        out[k] = r.get(k) if t == "string" else sorted(r.smembers(k))
    return out


def _items(state_tier="READY"):
    tier = {"job_id": "j1", "state": state_tier, "delegated_groups": [2, 5], "level": 1}
    child = {"job_id": "j1", "state": "PENDING", "delegated_groups": [], "level": 0}
    return [(tier, Repository.KEY_JOB, 1, 0),
            (child, Repository.KEY_JOB, 0, 2),
            (child, Repository.KEY_JOB, 0, 5)]


def test_matches_sequential_saves_on_empty_store():
    batch, seq = _pair()
    batch.save_batch(_items())
    for obj, prefix, level, group in _items():
        seq.save(obj=obj, key_prefix=prefix, level=level, group=group)
    assert _dump(batch) == _dump(seq)


def test_moves_the_state_index_like_save():
    batch, seq = _pair()
    for repo in (batch, seq):
        repo.save(obj={"job_id": "j1", "state": "PENDING"}, key_prefix=Repository.KEY_JOB,
                  level=1, group=0)
    batch.save_batch(_items("READY"))
    for obj, prefix, level, group in _items("READY"):
        seq.save(obj=obj, key_prefix=prefix, level=level, group=group)
    assert _dump(batch) == _dump(seq)
    assert "job:1:0:j1" not in batch.redis.smembers("state:1:0:PENDING")
    assert "job:1:0:j1" in batch.redis.smembers("state:1:0:READY")


def test_record_without_state_is_written_unindexed():
    repo, _ = _pair()
    repo.save_batch([({"job_id": "x"}, Repository.KEY_JOB, 0, 0)])
    assert json.loads(repo.redis.get("job:0:0:x")) == {"job_id": "x"}
    assert repo.redis.keys("state:*") == []


def test_empty_batch_is_a_noop():
    repo, _ = _pair()
    assert repo.save_batch([]) is True
    assert repo.redis.keys("*") == []


def test_agent_delegates_through_the_batch_unless_disabled():
    src = open(os.path.join(REPO, "swarm/agents/resource_agent.py")).read()
    body = src[src.index("def _delegate_to_children"):src.index("def refusal_retries_max")]
    assert "if self.delegation_batch_write:" in body
    assert "self.repository.save_batch(items)" in body
