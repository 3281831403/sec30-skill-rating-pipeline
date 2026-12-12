"""Pipeline: entry point wiring intake, counters, staging, answering, report.

The pipeline folds a batch of tickets into the counted grid, answers the
probes it is given and writes one canonical byte string for the count-table
state.  State may be kept across calls: later ingests are visible to the
staging cache because cached cells are live references, and replaying the
same probe batch is served warm at a strictly lower cost.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"SRP1"
DEFAULT_CACHE_CAPACITY = cache_module.DEFAULT_CAPACITY


class Pipeline:
    """Model state for one or more batches."""

    def __init__(self, capacity=DEFAULT_CACHE_CAPACITY, *, cache_capacity=None):
        if cache_capacity is not None:
            capacity = cache_capacity
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity=capacity)
        self._meter = {}
        self._reasons = {}
        # Expose the cumulative reason breakdown through the meter so the
        # report builder needs no extra parameter.
        self._meter["refused_by_kind"] = self._reasons
        self._answers = []
        self._last_query_stats = {
            "cost": 0, "reads": 0, "hits": 0, "misses": 0, "answers": 0,
        }

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        """Validate and fold a ticket batch; return acceptance counts."""
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)

        accepted = len(batch["accepted"])
        rejected = len(batch["rejected"])
        for reason, count in batch["reasons"].items():
            self._reasons[reason] = self._reasons.get(reason, 0) + count

        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", accepted)
        ingest.bump(self._meter, "rows_rejected", rejected)
        self._meter["cells"] = self._index.entries()
        return {"accepted": accepted, "rejected": rejected,
                "reasons": dict(batch["reasons"])}

    def query(self, requests):
        """Validate and answer a probe batch; only accepted probes answered."""
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)

        stats = {}
        self._answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter, stats)
        self._last_query_stats = stats

        self._meter["last_probe_cost"] = int(stats["cost"])
        self._meter["last_index_reads"] = int(stats["reads"])
        self._meter["last_cache_hits"] = int(stats["hits"])
        self._meter["last_cache_misses"] = int(stats["misses"])
        self._meter["last_probes"] = len(requests)
        self._meter["last_replies"] = len(self._answers)
        self._meter["last_dropped"] = len(batch["rejected"])

        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(self._answers))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        """Canonical, order-independent encoding of the counted state."""
        return self._index.dump()

    def report(self, truth=None):
        snapshot = self.snapshot()
        return report_module.build(
            self._answers, truth, self.metrics(), snapshot=snapshot)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch in a fresh pipeline."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = report_module.build(
        answers, truth, pipe.metrics(), snapshot=snapshot)
    return {"answers": answers, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
