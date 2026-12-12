"""Reporting: fold answers, refusals and meters into the 18-column summary.

The column order and names are the published contract in :data:`FIELDS`; the
summary always carries exactly those keys (no more, no less).  Query-side
columns describe the latest query pass, which is what makes a replayed batch
show a smaller probe cost; intake columns are cumulative for the pipeline's
whole life.
"""

from __future__ import annotations

import hashlib

FIELDS = ('tickets', 'rated', 'refused', 'refused_by_kind', 'probes', 'replies',
          'dropped', 'exact', 'exact_share', 'parse_cost', 'fold_cost',
          'probe_cost', 'reads', 'warm', 'cold', 'cells', 'fingerprint',
          'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]

FIELD_COUNT = len(FIELDS)


def score_answers(answers, truth):
    """Return ``(correct, seen)`` using the same rule as corpus.quality."""
    correct = 0
    seen = 0
    if not truth:
        return correct, seen
    for answer in answers:
        wanted = truth.get(answer.get("rid"))
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            correct += 1
    return correct, seen


def fingerprint(snapshot):
    """Short deterministic digest of the canonical archive."""
    if not snapshot:
        return ""
    return hashlib.sha256(bytes(snapshot)).hexdigest()[:16]


def build(answers, truth=None, metrics=None, snapshot=None):
    """Build the complete 18-field summary for ``answers``."""
    metrics = metrics or {}
    answers = list(answers or [])
    correct, seen = score_answers(answers, truth)
    share = (float(correct) / seen) if seen else 0.0

    reasons = metrics.get("refused_by_kind") or {}
    reasons = {str(code): int(count) for code, count in reasons.items()}

    if snapshot is None:
        byte_length = int(metrics.get("bytes", 0) or 0)
        digest = metrics.get("fingerprint", "") or ""
    else:
        snapshot = bytes(snapshot)
        byte_length = len(snapshot)
        digest = fingerprint(snapshot)

    last_probes = int(metrics.get("last_probes", len(answers)))
    summary = {
        SEEN: int(metrics.get("rows_seen", 0) or 0),
        KEPT: int(metrics.get("accepted", 0) or 0),
        DISCARDED: int(metrics.get("rows_rejected", 0) or 0),
        REASONS: reasons,
        PROBES: last_probes,
        ANSWERED: len(answers),
        REFUSED: int(metrics.get("last_dropped", 0) or 0),
        MATCHED: int(correct),
        SHARE: share,
        INTAKE: int(metrics.get("ingest_ops", 0) or 0),
        INDEX_COST: int(metrics.get("index_ops", 0) or 0),
        PROBE_COST: int(metrics.get("last_probe_cost",
                                    metrics.get("query_ops", 0)) or 0),
        READS: int(metrics.get("last_index_reads", 0) or 0),
        WARM: int(metrics.get("last_cache_hits", 0) or 0),
        COLD: int(metrics.get("last_cache_misses", 0) or 0),
        KEYS_FIELD: int(metrics.get("cells", 0) or 0),
        DIGEST: digest,
        BYTES: byte_length,
    }
    # Guard the published contract: exactly the 18 names, in order.
    if tuple(summary.keys()) != FIELDS:
        raise RuntimeError("report fields contract broken")
    return summary
