"""Bounded staging store in front of the counted grid.

The store is a capacity-limited LRU keyed by the composite
``(family, value)`` coordinate -- a bare value such as ``"solo"`` can exist
in both the ``queue`` and the ``result`` family and must never overwrite its
sibling.

Entries sourced from the index hold a *live* reference to the index cell, so
after more tickets are ingested the staged counters read the new state
instead of a stale copy.  Entries supplied through :meth:`store` hold the
plain statistic the caller gave them.

Capacity semantics:

* ``capacity=0`` disables staging entirely (every lookup misses);
* ``capacity=1`` remembers only the most recently used coordinate;
* the default of 30 bounds the store and evicts the least recently used.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"XCSRP1"


class Cache:
    """Composite-keyed, bounded LRU of per-coordinate counters."""

    def __init__(self, index=None, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        # (kind, value) -> {"kind":..., "value":..., "cell": live|None,
        #                   "stat": dict|None}
        self._items = OrderedDict()

    # -- capacity ----------------------------------------------------------

    @property
    def capacity(self):
        return self._capacity

    def clear(self):
        self._items.clear()

    def _make_entry(self, kind, value, cell=None, stat=None):
        return {"kind": kind, "value": value, "cell": cell, "stat": stat}

    def _put(self, key, entry):
        if self._capacity <= 0:
            return
        if key in self._items:
            self._items.move_to_end(key)
        self._items[key] = entry
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def _touch(self, key):
        entry = self._items.get(key)
        if entry is not None:
            self._items.move_to_end(key)
        return entry

    # -- reading -----------------------------------------------------------

    def _materialise(self, entry):
        if entry is None:
            return None
        cell = entry.get("cell")
        if cell is not None:
            return {"n": int(cell[0]), "top": list(cell[1])}
        stat = entry.get("stat") or {}
        return {"n": int(stat.get("n", 0)), "top": list(stat.get("top", []))}

    def lookup(self, kind, value, meter=None):
        """Return a fresh stat dict for a staged coordinate, or ``None``."""
        bump(meter, "query_ops")
        if self._capacity <= 0:
            bump(meter, "cache_misses")
            return None
        entry = self._touch((kind, value))
        if entry is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return self._materialise(entry)

    def resolve_cell(self, kind, value):
        """Return the live index cell for a staged coordinate, or ``None``."""
        if self._capacity <= 0:
            return None
        entry = self._touch((kind, value))
        if entry is None:
            return None
        return entry.get("cell")

    def peek(self, kind, value):
        """Non-LRU-updating read of a staged coordinate."""
        return self._materialise(self._items.get((kind, value)))

    # -- writing -----------------------------------------------------------

    def store(self, kind, value, stat, meter=None):
        """Stage a caller-supplied statistic ``{"n", "top"}``."""
        bump(meter, "cache_store")
        self._put((kind, value),
                  self._make_entry(kind, value, stat=dict(stat) if stat else {}))

    def store_cell(self, kind, value, cell, meter=None):
        """Stage a live index cell reference (no copy, never stale)."""
        bump(meter, "cache_store")
        self._put((kind, value),
                  self._make_entry(kind, value, cell=cell))

    # -- inspection / export ----------------------------------------------

    def entries(self):
        """Materialised ``(kind, value, n, top)`` rows in LRU order."""
        rows = []
        for entry in self._items.values():
            stat = self._materialise(entry)
            rows.append((entry["kind"], entry["value"],
                         int(stat["n"]), list(stat["top"])))
        return rows

    def dump(self, meter=None):
        """Compact JSON export of the currently staged rows."""
        rows = [[kind, value, n, list(top)]
                for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(rows, separators=(',', ':'),
                                   ensure_ascii=False).encode("utf-8")
