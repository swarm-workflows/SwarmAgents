"""Per-slot runtime prediction for an agent (`job_selection.runtime_estimate: predicted_slot`).

The model's features include the slot that runs the job, so one job has a different
prediction on each agent flavor. A submit-time prediction has to assume one reference slot;
here an agent asks for the prediction on each slot it prices: its own and its peers'.

The cost function runs on the selection, inbound and consensus threads, and none of them
may wait on the network. So `lookup` never blocks: it answers from the cache, and on a miss
it queues the key for a background worker and returns None. The caller then prices with the
submit-time estimate. Every counted lookup ends as exactly one of `hits`, `fallbacks`
(no answer yet, or the service failed for the key), `no_inputs` (the job has no
transformation name) or `no_slot` (the capacities are no usable slot); the last three are
all prices made WITHOUT a slot prediction. `generation` moves
whenever answers land, so a cost cached from a fallback is re-priced.

Cached per (transformation, job-name token, input-size bucket, file count, slot). The
bucketed size is what is SENT, so an entry is exactly the model's answer for the features
recorded in it, whichever job asked first.
"""

from __future__ import annotations

import logging
import math
import re
import threading
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple

from swarm.prediction.client import (
    RuntimePredictionError,
    RuntimePredictorClient,
    prediction_block,
    slot_row,
)

#: Keys of `job_selection.slot_prediction`. An unknown key is refused: a misspelt `url`
#: would otherwise run a whole cell on the fallback.
CONFIG_KEYS = ("url", "cpu_speed_mhz", "hostname", "timeout_s", "input_size_sig_digits",
               "retry_s", "cache_max", "batch_size")

_Key = Tuple[str, str, float, int, int, float]


def bucket_bytes(value: float, sig_digits: int) -> float:
    """`value` rounded to `sig_digits` significant digits; 0 digits keeps it exact."""
    value = float(value or 0.0)
    if sig_digits <= 0 or value <= 0 or not math.isfinite(value):
        return max(0.0, value) if math.isfinite(value) else 0.0
    magnitude = int(math.floor(math.log10(value)))
    step = 10.0 ** (magnitude - sig_digits + 1)
    return round(value / step) * step


def name_token(job_name: str) -> str:
    """The leading token of a Pegasus job name: all the service reads of it (its fallback
    for a transformation it does not know splits the name on `-` and `_`)."""
    return re.split(r"[-_]", str(job_name or ""))[0] or "unknown"


class SlotPredictor:
    """Non-blocking cache of per-slot predictions, filled by one background thread."""

    def __init__(self, url: str, cpu_speed_mhz: float = 2600.0, hostname: str = "unknown",
                 timeout_s: float = 5.0, input_size_sig_digits: int = 2,
                 retry_s: float = 30.0, cache_max: int = 65536, batch_size: int = 500,
                 client: Optional[RuntimePredictorClient] = None,
                 logger: Optional[logging.Logger] = None):
        if not float(cpu_speed_mhz) > 0:
            raise ValueError(f"slot_prediction.cpu_speed_mhz must be > 0, got {cpu_speed_mhz!r}")
        if int(cache_max) < 1 or int(batch_size) < 1:
            raise ValueError("slot_prediction.cache_max and batch_size must be >= 1")
        if float(retry_s) < 0 or int(input_size_sig_digits) < 0:
            raise ValueError("slot_prediction.retry_s and input_size_sig_digits must be >= 0")
        self.client = client or RuntimePredictorClient(url, timeout_s=float(timeout_s),
                                                       batch_size=int(batch_size))
        self.url = self.client.base_url
        self.cpu_speed_mhz = float(cpu_speed_mhz)
        self.hostname = str(hostname)
        self.sig_digits = int(input_size_sig_digits)
        self.retry_s = float(retry_s)
        self.cache_max = int(cache_max)
        self.batch_size = int(batch_size)
        self.logger = logger or logging.getLogger(__name__)

        self._lock = threading.Lock()
        self._cache: "OrderedDict[_Key, dict]" = OrderedDict()   # answered keys
        self._failed: Dict[_Key, Tuple[float, str]] = {}          # key -> (retry at, why)
        self._pending: "OrderedDict[_Key, dict]" = OrderedDict()  # key -> request row
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.generation = 0
        self._stats = {"lookups": 0, "hits": 0, "fallbacks": 0, "no_inputs": 0, "no_slot": 0,
                       "requests": 0, "rows": 0, "errors": 0, "unusable": 0, "evicted": 0}
        self._last_error: Optional[str] = None
        self._model: Optional[dict] = None

    @classmethod
    def from_config(cls, cfg: Optional[dict], logger=None) -> "SlotPredictor":
        """Build from `job_selection.slot_prediction`, refusing a missing URL or unknown key."""
        cfg = dict(cfg or {})
        unknown = sorted(set(cfg) - set(CONFIG_KEYS))
        if unknown:
            raise ValueError(
                f"job_selection.slot_prediction has unknown key(s) {unknown}; "
                f"known: {', '.join(CONFIG_KEYS)}")
        if not cfg.get("url"):
            raise ValueError(
                "job_selection.runtime_estimate: predicted_slot needs "
                "job_selection.slot_prediction.url (the prediction service)")
        return cls(logger=logger, **cfg)

    # ---------- keys ----------
    def _key_and_row(self, inputs: dict, capacities) -> Optional[Tuple[_Key, dict]]:
        cores = getattr(capacities, "core", None)
        ram = getattr(capacities, "ram", None)
        if not cores or cores <= 0 or ram is None or ram < 0:
            return None
        cpu_count = max(1, int(math.ceil(float(cores))))
        ram_gb = round(float(ram), 3)
        token = name_token(inputs.get("job_name"))
        size = bucket_bytes(inputs.get("input_bytes_total"), self.sig_digits)
        files = int(inputs.get("input_files_count") or 0)
        key = (str(inputs["transformation"]), token, size, files, cpu_count, ram_gb)
        row = slot_row({"job_name": token, "transformation": key[0],
                        "input_bytes_total": size, "input_files_count": files},
                       self.hostname, cpu_count, self.cpu_speed_mhz, ram_gb)
        return key, row

    # ---------- the non-blocking side ----------
    def lookup(self, job, capacities, count: bool = True) -> Optional[dict]:
        """The prediction block for `job` on a slot of `capacities`, or None.

        Never blocks. None means: the job has no transformation name, the slot is unusable,
        the service failed for this key (retried after `retry_s`), or the answer has not
        arrived yet; in the last two cases the key is queued. `count=False` reads without
        touching the counters (the executing agent recording what it priced with).
        """
        inputs = getattr(job, "prediction_inputs", None)
        if not inputs:
            if count:
                with self._lock:
                    self._stats["lookups"] += 1
                    self._stats["no_inputs"] += 1
            return None
        pair = self._key_and_row(inputs, capacities)
        if pair is None:
            if count:
                with self._lock:
                    self._stats["lookups"] += 1
                    self._stats["no_slot"] += 1
            return None
        key, row = pair
        queued = False
        with self._lock:
            if count:
                self._stats["lookups"] += 1
            block = self._cache.get(key)
            if block is not None:
                self._cache.move_to_end(key)
                if count:
                    self._stats["hits"] += 1
                return block
            if count:
                self._stats["fallbacks"] += 1
            failed = self._failed.get(key)
            if failed is not None and failed[0] > time.monotonic():
                return None
            if key not in self._pending:
                self._pending[key] = row
                queued = True
        if queued:
            self._wake.set()
        return None

    def prefetch(self, job, slots) -> None:
        """Queue `job` on every slot in `slots` (capacities) without counting a lookup."""
        for capacities in slots:
            if capacities is not None:
                self.lookup(job, capacities, count=False)

    # ---------- the worker ----------
    def start(self) -> None:
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, name="slot-predictor",
                                            daemon=True)
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=self.client.timeout_s + 1.0)

    def _run(self) -> None:
        try:
            health = self.client.health()
            with self._lock:
                self._model = {k: health.get(k) for k in
                               ("model_path", "known_transformations") if k in health}
        except RuntimePredictionError as exc:
            self._note_error(str(exc))
        while not self._stop.is_set():
            self._wake.wait(timeout=1.0)
            self._wake.clear()
            while not self._stop.is_set() and self.drain_once():
                pass

    def _note_error(self, message: str) -> None:
        with self._lock:
            self._stats["errors"] += 1
            first = self._last_error != message
            self._last_error = message
        if first:
            self.logger.warning(f"[SLOT_PRED] {message}; pricing with the submit-time estimate")

    def drain_once(self) -> int:
        """Send one batch of queued keys and store the answers; the number of keys taken.
        Public so a test can drive the worker without a thread."""
        with self._lock:
            batch: List[Tuple[_Key, dict]] = []
            while self._pending and len(batch) < self.batch_size:
                batch.append(self._pending.popitem(last=False))
        if not batch:
            return 0
        rows = [row for _key, row in batch]
        try:
            results = self.client.predict(rows)
        except RuntimePredictionError as exc:
            retry_at = time.monotonic() + self.retry_s
            with self._lock:
                self._stats["requests"] += 1
                for key, _row in batch:
                    self._failed[key] = (retry_at, "service error")
            self._note_error(str(exc))
            return len(batch)
        answered = 0
        with self._lock:
            self._stats["requests"] += 1
            self._stats["rows"] += len(rows)
            for (key, row), result in zip(batch, results):
                block, reason = prediction_block(result if isinstance(result, dict) else {}, row)
                if block is None:
                    self._stats["unusable"] += 1
                    self._failed[key] = (time.monotonic() + self.retry_s, reason or "unusable")
                    continue
                block["scope"] = "slot"
                self._failed.pop(key, None)
                self._cache[key] = block
                answered += 1
            while len(self._cache) > self.cache_max:
                self._cache.popitem(last=False)
                self._stats["evicted"] += 1
            if answered:
                self.generation += 1
                self._last_error = None
        return len(batch)

    # ---------- reporting ----------
    def stats(self) -> Dict[str, Any]:
        with self._lock:
            out: Dict[str, Any] = dict(self._stats)
            out.update(url=self.url, cached=len(self._cache), pending=len(self._pending),
                       failed_keys=len(self._failed), generation=self.generation,
                       last_error=self._last_error, model=self._model,
                       cpu_speed_mhz=self.cpu_speed_mhz, hostname=self.hostname,
                       input_size_sig_digits=self.sig_digits)
        return out
