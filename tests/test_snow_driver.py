"""Snow driver robustness (2026-12-06): finalizes on their own pool, never inline on the
driver; a watchdog that logs a stalled driver's stack and restarts a dead one."""
import os
import sys
import threading
import time
from unittest.mock import MagicMock

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from swarm.consensus.gossip_engine import GossipConsensusEngine  # noqa: E402


def _engine():
    host = MagicMock()
    eng = GossipConsensusEngine(agent_id=1, host=host, transport=MagicMock(), router=MagicMock())
    return eng, host


class _State:
    def __init__(self):
        self.finalized = False
        self.proposal = MagicMock(object_id="job-1", p_id="p-1")


class TestFinalizePool:
    def test_started_engine_has_a_finalize_pool_of_its_own(self):
        eng, _ = _engine()
        eng.start()
        try:
            assert eng._finalize_pool is not None and eng._finalize_pool is not eng._send_pool
        finally:
            eng.stop()
        assert eng._finalize_pool is None

    def test_finalize_runs_off_the_calling_thread(self):
        eng, _ = _engine()
        eng.start()
        seen = []
        done = threading.Event()
        eng._finalize_work = lambda st, c, r: (seen.append(threading.current_thread().name),
                                               done.set())
        try:
            eng._finalize(_State(), 1, "t")
            assert done.wait(2)
            assert seen[0].startswith("snow-final-1")
        finally:
            eng.stop()

    def test_a_refusing_pool_does_not_finalize_inline(self):
        eng, _ = _engine()
        pool = MagicMock()
        pool.submit.side_effect = RuntimeError("shut down")
        eng._finalize_pool = pool
        seen, done = [], threading.Event()
        eng._finalize_work = lambda st, c, r: (seen.append(threading.current_thread()),
                                               done.set())
        eng._finalize(_State(), 1, "t")
        assert done.wait(2)
        assert seen[0] is not threading.current_thread()

    def test_never_started_engine_finalizes_inline(self):
        eng, _ = _engine()
        seen = []
        eng._finalize_work = lambda st, c, r: seen.append(threading.current_thread())
        eng._finalize(_State(), 1, "t")
        assert seen == [threading.current_thread()]


class TestWatchdog:
    def test_a_dead_driver_is_restarted(self):
        eng, host = _engine()
        eng.start()
        try:
            eng._stop.set()                         # let the driver exit on its own …
            eng._thread.join(2)
            eng._stop.clear()                       # … without a stop(): it died
            assert not eng._thread.is_alive()
            assert eng.check_driver() is True
            assert eng._thread.is_alive() and eng.driver_restarts == 1
            assert eng.consensus_stats()["driver_restarts"] == 1
        finally:
            eng.stop()

    def test_a_live_driver_or_a_stopped_engine_is_left_alone(self):
        eng, _ = _engine()
        eng.start()
        try:
            assert eng.check_driver() is False
        finally:
            eng.stop()
        assert eng.check_driver() is False

    def test_a_stall_logs_the_stack_once_per_episode(self):
        eng, host = _engine()
        gate = threading.Event()
        eng._tick = lambda now: gate.wait(5)        # the driver wedges inside a tick
        eng.start()
        try:
            time.sleep(0.1)
            eng.driver_stall_s = 0.05
            assert eng._check_stall(False) is True
            assert eng._check_stall(True) is True
            assert eng.driver_stalls == 1
            msgs = [c.args[0] for c in host.log_warn.call_args_list]
            assert sum("has not ticked" in m for m in msgs) == 1
            assert any("gate.wait" in m or "wait" in m for m in msgs)
        finally:
            gate.set()
            eng.stop()

    def test_stats_carry_the_counters(self):
        eng, _ = _engine()
        st = eng.consensus_stats()
        assert st["driver_stalls"] == 0 and st["driver_restarts"] == 0


class TestRedisTimeouts:
    def _client(self, **extra):
        from swarm.agents.agent_grpc import make_redis_client
        return make_redis_client({"host": "127.0.0.1", "port": 6379, **extra})

    def test_timeouts_are_set_and_configurable(self):
        kw = self._client().connection_pool.connection_kwargs
        assert kw["socket_timeout"] == 30.0 and kw["socket_connect_timeout"] == 5.0
        kw = self._client(socket_timeout_s=7, connect_timeout_s=2).connection_pool.connection_kwargs
        assert kw["socket_timeout"] == 7.0 and kw["socket_connect_timeout"] == 2.0

    def test_a_timeout_is_not_retried(self):
        """A command that times out is sent once: a retry could apply a write twice."""
        import socket
        import redis.exceptions as rexc
        srv = socket.socket()
        srv.bind(("127.0.0.1", 0))
        srv.listen(8)
        port = srv.getsockname()[1]
        received, conns = [], []

        def serve():                      # handshake only; never answers a command
            srv.settimeout(5)
            try:
                while True:
                    c, _ = srv.accept()
                    conns.append(c)
                    c.settimeout(0.5)
                    try:
                        while True:
                            data = c.recv(4096)
                            if not data:
                                break
                            received.append(data)
                            # Answer the connection handshake; leave the command unanswered.
                            if b"HELLO" in data:
                                c.sendall(b"%1\r\n+proto\r\n:3\r\n")
                            n_client = data.count(b"CLIENT")
                            if n_client:
                                c.sendall(b"+OK\r\n" * n_client)
                    except OSError:
                        pass
            except OSError:
                pass
        t = threading.Thread(target=serve, daemon=True)
        t.start()
        from swarm.agents.agent_grpc import make_redis_client
        r = make_redis_client({"host": "127.0.0.1", "port": port, "socket_timeout_s": 0.3,
                               "health_check_interval_s": 0})
        try:
            r.incr("k")
            assert False, "expected a timeout"
        except rexc.TimeoutError:
            pass
        finally:
            srv.close()
            for c in conns:
                c.close()
        sent = b"".join(received)
        assert sent.count(b"INCR") == 1

    def test_connection_errors_are_still_retried(self):
        import redis.exceptions as rexc
        retry = self._client().connection_pool.connection_kwargs["retry"]
        assert rexc.ConnectionError in retry._supported_errors
        assert rexc.TimeoutError not in retry._supported_errors
