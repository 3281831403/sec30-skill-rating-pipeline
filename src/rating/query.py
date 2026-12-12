"""Probe answering: canonical probes in, exact ``(total, head)`` out.

The answer path resolves a coordinate through the bounded staging cache and
only reads the counted cell from the index on a cold miss.  Every primitive
of the pass is booked into a small ledger so the reported ``probe_cost`` is
real work rather than the number of questions: a cold coordinate costs the
base dispatch plus one cell read/fold, while a replayed batch is served from
the warm store and therefore costs strictly less.
"""

from __future__ import annotations

from .ingest import bump

# Work units charged per accepted probe and per cold index-cell resolution.
BASE_PROBE_COST = 1
COLD_CELL_COST = 2


def answer(index, cache, request, meter=None, stats=None):
    """Answer one canonical probe from live counters."""
    kind = request["facet"]
    value = request["key"]
    want = request["want"]

    cell = None
    cold = True
    if cache is not None:
        cell = cache.resolve_cell(kind, value)
        if cell is not None:
            cold = False

    if cell is None:
        # Cold coordinate: the one and only index read for this cell in the
        # pass (the cache memoises the live cell afterwards).
        stat = index.examine(kind, value, meter)
        bump(meter, "index_reads")
        bump(meter, "cache_misses")
        live = index.cell_ref(kind, value)
        if cache is not None:
            if live is not None:
                cache.store_cell(kind, value, live, meter)
            else:
                cache.store(kind, value, stat, meter)
        cell = live if live is not None else [int(stat["n"]), list(stat["top"])]
        if stats is not None:
            stats["misses"] += 1
            stats["reads"] += 1
    else:
        bump(meter, "cache_hits")
        if stats is not None:
            stats["hits"] += 1

    total = int(cell[0])
    head = list(cell[1][:want])

    cost = BASE_PROBE_COST + (COLD_CELL_COST if cold else 0)
    bump(meter, "query_ops", cost)
    if stats is not None:
        stats["cost"] += cost
        stats["answers"] += 1

    return {"rid": request.get("rid"), "total": total, "head": head}


def answer_all(index, cache, requests, meter=None, stats=None):
    """Answer every accepted probe in input order.

    When ``stats`` is a dict it is reset/accumulated with the pass ledger
    (``cost``, ``reads``, ``hits``, ``misses``, ``answers``).
    """
    if stats is None:
        stats = {}
    stats.setdefault("cost", 0)
    stats.setdefault("reads", 0)
    stats.setdefault("hits", 0)
    stats.setdefault("misses", 0)
    stats.setdefault("answers", 0)
    return [answer(index, cache, request, meter, stats) for request in requests]
