"""Counted grid: one cell per ``(family, canonical value)``.

A ticket contributes to all five families.  The first two families are the
normalised queue / result vocabularies; the other three are banded families
whose rules are shared with ``tests/corpus.py`` so the counters match the
independent ground truth.

Each cell keeps the total count and the six *smallest* ticket identifiers.
Keeping the sorted prefix (rather than insertion order) makes the delivered
heads identical for any ingestion order, and is enough because no probe asks
for more than ``MAX_HEAD`` ids.
"""

from __future__ import annotations

import bisect
import json

from .ingest import (BAND_CODES, BAND_EDGES, FACETS, ID_FIELD, KEY_POOLS,
                      MAX_HEAD, N1, N2, N3, bump)

KINDS = FACETS
TOP = MAX_HEAD
HEADER = b"SRP1"
DUMP_VERSION = 1

# Fixed coordinate order of the 21 possible cells.  A compact ``cell_id`` in
# this table is what makes the archive independent of dict iteration and
# ingestion order.
CELL_ORDER = [(facet, key) for facet in FACETS for key in KEY_POOLS[facet]]
CELL_ID = {coord: idx for idx, coord in enumerate(CELL_ORDER)}

# Band source descriptors understood by ``key_of``.
_BAND_SOURCE = {
    'deltab': N1,
    'kband': N2,
    'swingb': N1 + '+' + N2,
}


def band_code(value, edges, codes):
    """Code for ``value`` in one banded family (same rule as corpus.band)."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Canonical cell value a canonical record contributes to ``kind``."""
    if kind in KEY_POOLS and kind in ('queue', 'result'):
        return record[kind]
    edges = BAND_EDGES[kind]
    codes = BAND_CODES[kind]
    source = _BAND_SOURCE[kind]
    if '+' in source:
        left, right = source.split('+')
        value = record[left] + record[right]
    elif source.startswith('|'):  # pragma: no cover - kept for rule parity
        left, right = source.strip('|').split('-')
        value = abs(record[left] - record[right])
    else:
        value = record[source]
    return band_code(value, edges, codes)


class Index:
    """Counters keyed by ``(family, value)`` with sorted head prefixes."""

    def __init__(self):
        # coord -> [count, sorted_top_ids]
        self._cells = {}

    def add(self, record, meter=None):
        """Fold one canonical record into every family cell."""
        ticket = record[ID_FIELD]
        for kind in KINDS:
            bump(meter, 'index_ops')
            value = key_of(kind, record)
            coord = (kind, value)
            cell = self._cells.get(coord)
            if cell is None:
                cell = [0, []]
                self._cells[coord] = cell
            cell[0] += 1
            tops = cell[1]
            if len(tops) < TOP:
                bisect.insort(tops, ticket)
            elif ticket < tops[-1]:
                bisect.insort(tops, ticket)
                if len(tops) > TOP:
                    del tops[TOP:]

    def entries(self):
        """Number of populated cells (the ``cells`` summary gauge)."""
        return len(self._cells)

    def keys(self):
        """Populated ``(family, value)`` coordinates in canonical order."""
        present = set(self._cells)
        return [coord for coord in CELL_ORDER if coord in present]

    def examine(self, kind, value, meter=None):
        """Return a fresh ``{"n", "top"}`` snapshot of one cell."""
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": list(cell[1])}

    def cell_ref(self, kind, value):
        """Return the mutable live ``[count, tops]`` cell or ``None``.

        The staging cache uses this so its materialised counters can never go
        stale after later tickets are folded into the index.
        """
        return self._cells.get((kind, value))

    # -- archive -----------------------------------------------------------

    def count_rows(self):
        """``[cell_id, count]`` for every populated cell in fixed order."""
        rows = []
        for coord in self.keys():
            rows.append([CELL_ID[coord], int(self._cells[coord][0])])
        return rows

    def dump(self, meter=None):
        """Canonical, order-independent encoding of the count table.

        Only the coordinate and its count are archived here: the head ticket
        prefixes are live answering state and the published size line is the
        compact count-table encoding.  The payload is a compact JSON document
        framed by the ``SRP1`` magic.
        """
        bump(meter, 'dump_ops')
        payload = json.dumps(
            {"v": DUMP_VERSION, "c": self.count_rows()},
            separators=(',', ':'), ensure_ascii=False,
        ).encode('utf-8')
        return HEADER + payload

    @classmethod
    def load(cls, data):
        """Restore an index from :meth:`dump` (counts only)."""
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        document = json.loads(data[len(HEADER):].decode('utf-8'))
        instance = cls()
        for cell_id, count in document.get("c", []):
            kind, value = CELL_ORDER[int(cell_id)]
            instance._cells[(kind, value)] = [int(count), []]
        return instance
