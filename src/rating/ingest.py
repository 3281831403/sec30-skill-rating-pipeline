"""Intake for the 技能评分结算 pipeline.

Every raw ticket and every probe passes a strict reader before it reaches the
counters.  Records that only differ by casing or surrounding whitespace are
canonicalised; records that violate the schema are refused with a stable
reason code and never touch the counters.

The reason codes are the sub-items of ``refused_by_kind``; exactly one code is
attributed to each rejected item, so the per-reason counts always sum to the
number of refusals.
"""

from __future__ import annotations

SCHEMA = ('ticket', 'queue', 'result', 'delta', 'kfactor', 'streak')
ID_FIELD = 'ticket'
WORD_FIELD = 'queue'
CODE_FIELD = 'result'
N1 = 'delta'
N2 = 'kfactor'
N3 = 'streak'

FACETS = ('queue', 'result', 'deltab', 'kband', 'swingb')

WORDS = ('solo', 'duo', 'squad', 'brawl', 'custom')
CODES = ('win', 'loss', 'draw', 'void')

# Inclusive legal ranges for the three numeric fields.
RANGES = {
    N1: (0, 12),
    N2: (0, 9),
    N3: (0, 20),
}

# Band families, kept in lock-step with tests/corpus.py::BANDS.
BAND_EDGES = {
    'deltab': (2, 5, 9),
    'kband': (2, 4, 7),
    'swingb': (4, 9, 15),
}
BAND_CODES = {
    'deltab': ('d0', 'd1', 'd2', 'd3'),
    'kband': ('e0', 'e1', 'e2', 'e3'),
    'swingb': ('s0', 's1', 's2', 's3'),
}

# All legal probe keys per family, in canonical (fixed) order.
KEY_POOLS = {
    'queue': WORDS,
    'result': CODES,
    'deltab': BAND_CODES['deltab'],
    'kband': BAND_CODES['kband'],
    'swingb': BAND_CODES['swingb'],
}

MAX_HEAD = 6
MAX_WANT = MAX_HEAD
MAX_ID = 18

# Stable refusal reason codes.
R_NOT_RECORD = 'not_a_record'
R_MISSING = 'missing_field'
R_BAD_TICKET = 'bad_ticket'
R_BAD_QUEUE = 'bad_queue'
R_BAD_RESULT = 'bad_result'
R_BAD_NUMBER = 'bad_number'
R_BAD_REQUEST = 'bad_request'
R_MISSING_RID = 'missing_rid'
R_BAD_RID = 'bad_rid'
R_MISSING_FACET = 'missing_facet'
R_BAD_FACET = 'bad_facet'
R_BAD_KEY = 'bad_key'
R_UNKNOWN_KEY = 'unknown_key'
R_BAD_WANT = 'bad_want'
R_DUPLICATE_RID = 'duplicate_rid'


class Rejected(ValueError):
    """Raised by the strict single-record reader for an invalid item."""

    def __init__(self, reason, message=''):
        super().__init__(message or reason)
        self.reason = reason


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _strict_int(value):
    """Return ``value`` only when it is a genuine ``int`` (not bool/str)."""
    if type(value) is int:
        return value
    return None


def validate_record(raw):
    """Validate one raw ticket.

    Returns ``(canonical_record, None)`` on success or
    ``(None, reason_code)`` on refusal.  Exactly one reason is returned per
    rejected record.
    """
    if not isinstance(raw, dict):
        return None, R_NOT_RECORD

    # --- identifier -------------------------------------------------------
    ticket = raw.get(ID_FIELD)
    if ticket is None:
        return None, R_MISSING
    if not isinstance(ticket, str):
        return None, R_BAD_TICKET
    ticket = ticket.strip()
    if not ticket or len(ticket) > MAX_ID or any(ch.isspace() for ch in ticket):
        return None, R_BAD_TICKET

    # --- queue vocabulary (case / surrounding space are folded) -----------
    queue = raw.get(WORD_FIELD)
    if queue is None:
        return None, R_MISSING
    if not isinstance(queue, str):
        return None, R_BAD_QUEUE
    queue = queue.strip().lower()
    if queue not in WORDS:
        return None, R_BAD_QUEUE

    # --- result vocabulary ------------------------------------------------
    result = raw.get(CODE_FIELD)
    if result is None:
        return None, R_MISSING
    if not isinstance(result, str):
        return None, R_BAD_RESULT
    result = result.strip().lower()
    if result not in CODES:
        return None, R_BAD_RESULT

    # --- numeric fields: real ints inside their inclusive ranges ---------
    numbers = {}
    for name in (N1, N2, N3):
        value = raw.get(name)
        if value is None:
            return None, R_MISSING
        ivalue = _strict_int(value)
        if ivalue is None:
            return None, R_BAD_NUMBER
        low, high = RANGES[name]
        if ivalue < low or ivalue > high:
            return None, R_BAD_NUMBER
        numbers[name] = ivalue

    record = {
        ID_FIELD: ticket,
        WORD_FIELD: queue,
        CODE_FIELD: result,
        N1: numbers[N1],
        N2: numbers[N2],
        N3: numbers[N3],
    }
    return record, None


def normalize_record(raw, meter=None):
    """Canonicalise one ticket or raise :class:`Rejected` with its reason."""
    bump(meter, 'ingest_ops')
    record, reason = validate_record(raw)
    if record is None:
        raise Rejected(reason)
    return record


def validate_request(raw, seen_rids=None):
    """Validate one raw probe.

    ``seen_rids`` is the set of canonical rids already accepted in the same
    batch; a repeated rid is refused as ``duplicate_rid``.  Returns
    ``(canonical_request, None)`` or ``(None, reason_code)``.
    """
    if not isinstance(raw, dict):
        return None, R_BAD_REQUEST

    rid = raw.get('rid')
    if rid is None:
        return None, R_MISSING_RID
    if not isinstance(rid, str) or not rid.strip():
        return None, R_BAD_RID
    rid = rid.strip()
    if seen_rids is not None and rid in seen_rids:
        return None, R_DUPLICATE_RID

    facet = raw.get('facet')
    if facet is None:
        return None, R_MISSING_FACET
    if not isinstance(facet, str):
        return None, R_BAD_FACET
    facet = facet.strip().lower()
    if facet not in KEY_POOLS:
        return None, R_BAD_FACET

    key = raw.get('key')
    if key is None:
        return None, R_BAD_KEY
    if not isinstance(key, str):
        return None, R_BAD_KEY
    key = key.strip().lower()
    if key not in KEY_POOLS[facet]:
        return None, R_UNKNOWN_KEY

    want = raw.get('want')
    want_value = _strict_int(want)
    if want_value is None:
        return None, R_BAD_WANT
    if want_value < 1 or want_value > MAX_WANT:
        return None, R_BAD_WANT

    return {'rid': rid, 'facet': facet, 'key': key, 'want': want_value}, None


def normalize_request(raw, meter=None):
    """Canonicalise one probe or raise :class:`Rejected`."""
    bump(meter, 'request_ops')
    request, reason = validate_request(raw)
    if request is None:
        raise Rejected(reason)
    return request


def ingest_batch(rows, meter=None):
    """Split a ticket batch into accepted canonical records and refusals.

    The returned ``reasons`` mapping counts every refusal by code and its
    values sum to ``len(rejected)``.
    """
    accepted = []
    rejected = []
    reasons = {}
    for raw in rows:
        # One field-validation step per schema field is the intake work unit.
        bump(meter, 'ingest_ops', len(SCHEMA))
        record, reason = validate_record(raw)
        if record is None:
            rejected.append({'raw': raw, 'reason': reason})
            reasons[reason] = reasons.get(reason, 0) + 1
        else:
            accepted.append(record)
    return {'accepted': accepted, 'rejected': rejected, 'reasons': reasons}


def request_batch(requests, meter=None):
    """Split a probe batch into accepted canonical probes and refusals.

    Duplicate rids inside this batch are refused; refusal of one probe never
    removes or alters any other probe.
    """
    accepted = []
    rejected = []
    reasons = {}
    seen_rids = set()
    for raw in requests:
        bump(meter, 'request_ops', 4)
        request, reason = validate_request(raw, seen_rids)
        if request is None:
            rejected.append({'raw': raw, 'reason': reason})
            reasons[reason] = reasons.get(reason, 0) + 1
            bump(meter, 'probes_rejected')
        else:
            seen_rids.add(request['rid'])
            accepted.append(request)
    return {'accepted': accepted, 'rejected': rejected, 'reasons': reasons}
