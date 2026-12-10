"""Heap-based k-way merge with seqno dedup ("latest wins").

Each input iterator yields records in key order.  Two record shapes are
accepted and may be mixed within one merge:

* the historical four-element record ``(op, seqno, key, value)``;
* the five-element record ``(op, seqno, key, value, expire_at)`` used when an
  expiration has to survive compaction (``expire_at`` is None for an ordinary
  record inside that shape).

``kway_merge`` yields exactly one record per distinct key — the one with the
highest seqno across all inputs — preserving that winning record's exact
shape.  With ``drop_tombstones=True`` (used only for bottom-level compaction,
where no older data can exist below) a kept DELETE is not emitted at all.

Memory is O(#sources): only one record per input lives on the heap, so
arbitrarily large files stream through.
"""

import heapq


def _record_parts(rec):
    """Return (op, seqno, key, value) regardless of the record shape."""
    return rec[0], rec[1], rec[2], rec[3]


def kway_merge(iterators, drop_tombstones=False):
    from .record import OP_DELETE

    heap = []
    # Each heap item: (key, -seqno, tiebreak_index, record, iterator)
    # tiebreak_index keeps the heap from ever comparing iterators/records when
    # (key, -seqno) collide (which shouldn't happen with unique seqnos, but be
    # defensive).
    counter = 0
    for it in iterators:
        it = iter(it)
        try:
            rec = next(it)
        except StopIteration:
            continue
        op, seqno, key, value = _record_parts(rec)
        heap.append((key, -seqno, counter, rec, it))
        counter += 1
    heapq.heapify(heap)

    while heap:
        key, neg_seqno, _, rec, it = heapq.heappop(heap)
        # advance the popped iterator and re-push
        try:
            nxt = next(it)
            heapq.heappush(heap, (nxt[2], -nxt[1], counter, nxt, it))
            counter += 1
        except StopIteration:
            pass

        # rec is the highest-seqno record for `key` seen so far at the top.
        # Drain any other entries with the same key (they are older).
        while heap and heap[0][0] == key:
            _, _, _, dup_rec, dup_it = heapq.heappop(heap)
            try:
                nxt = next(dup_it)
                heapq.heappush(heap, (nxt[2], -nxt[1], counter, nxt, dup_it))
                counter += 1
            except StopIteration:
                pass

        op = rec[0]
        if drop_tombstones and op == OP_DELETE:
            continue
        yield rec
