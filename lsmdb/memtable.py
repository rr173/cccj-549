"""In-memory write buffer.

Holds `key -> (seqno, op, value, expire_at)` with at most one (the newest)
record per key. Needs O(log n) insert and ordered range iteration.
``expire_at`` is None for ordinary records and an absolute timestamp for a
formal PUT that carries an expiration.

Two backends:
  * ``sortedcontainers.SortedDict`` when available (fast, common).
  * A small built-in skip list (zero-dependency fallback).

``Options.memtable_impl`` selects; the test suite runs both.
"""

import random

from .record import OP_DELETE, OP_PUT, encoded_size  # noqa: F401

try:
    from sortedcontainers import SortedDict  # type: ignore

    _HAVE_SORTEDCONTAINERS = True
except ImportError:  # pragma: no cover - exercised when dep missing
    _HAVE_SORTEDCONTAINERS = False


# Per-entry bookkeeping overhead estimate (dict slot, tuple, pointers).
_ENTRY_OVERHEAD = 64


class _SkipListNode:
    __slots__ = ("key", "value", "forward")

    def __init__(self, key, value, level):
        self.key = key
        self.value = value
        self.forward = [None] * level


class SkipList:
    """A minimal ordered map: __setitem__/__getitem__/__contains__/get,
    plus ``irange(lo, hi)`` yielding keys in [lo, hi).  Pure Python, zero deps.
    """

    _MAX_LEVEL = 16
    _P = 0.5

    def __init__(self, seed=None):
        self._head = _SkipListNode(None, None, self._MAX_LEVEL)
        self._level = 1
        self._len = 0
        self._rng = random.Random(seed)

    def _random_level(self):
        lvl = 1
        while self._rng.random() < self._P and lvl < self._MAX_LEVEL:
            lvl += 1
        return lvl

    def __len__(self):
        return self._len

    def __setitem__(self, key, value):
        update = [None] * self._MAX_LEVEL
        node = self._head
        for i in range(self._level - 1, -1, -1):
            while node.forward[i] is not None and node.forward[i].key < key:
                node = node.forward[i]
            update[i] = node
        nxt = node.forward[0]
        if nxt is not None and nxt.key == key:
            nxt.value = value  # overwrite
            return
        lvl = self._random_level()
        if lvl > self._level:
            for i in range(self._level, lvl):
                update[i] = self._head
            self._level = lvl
        new = _SkipListNode(key, value, lvl)
        for i in range(lvl):
            new.forward[i] = update[i].forward[i]
            update[i].forward[i] = new
        self._len += 1

    def _find(self, key):
        node = self._head
        for i in range(self._level - 1, -1, -1):
            while node.forward[i] is not None and node.forward[i].key < key:
                node = node.forward[i]
        nxt = node.forward[0]
        if nxt is not None and nxt.key == key:
            return nxt
        return None

    def __getitem__(self, key):
        n = self._find(key)
        if n is None:
            raise KeyError(key)
        return n.value

    def __contains__(self, key):
        return self._find(key) is not None

    def get(self, key, default=None):
        n = self._find(key)
        return default if n is None else n.value

    def __iter__(self):
        node = self._head.forward[0]
        while node is not None:
            yield node.key
            node = node.forward[0]

    def items(self):
        node = self._head.forward[0]
        while node is not None:
            yield node.key, node.value
            node = node.forward[0]

    def irange(self, lo=None, hi=None, inclusive=(True, False)):
        """Yield keys in range. Defaults to [lo, hi) like SortedDict.irange."""
        lo_inc, hi_inc = inclusive
        node = self._head
        if lo is not None:
            for i in range(self._level - 1, -1, -1):
                while node.forward[i] is not None and (
                    node.forward[i].key < lo
                    or (not lo_inc and node.forward[i].key == lo)
                ):
                    node = node.forward[i]
        node = node.forward[0]
        while node is not None:
            if hi is not None:
                if hi_inc:
                    if node.key > hi:
                        break
                else:
                    if node.key >= hi:
                        break
            yield node.key
            node = node.forward[0]


class MemTable:
    """Ordered write buffer keyed by bytes.

    Value stored is the tuple ``(seqno, op, value, expire_at)``.  ``expire_at``
    is None for ordinary records and an absolute uint64 timestamp for a formal
    PUT with an expiration.  A later put/delete of the same key overwrites in
    place (and replaces any prior expiration), so the memtable always holds the
    newest record per key.
    """

    def __init__(self, impl="auto", seed=None):
        if impl not in ("auto", "skiplist", "sorteddict"):
            raise ValueError("unknown memtable_impl: %r" % (impl,))
        if impl == "sorteddict" and not _HAVE_SORTEDCONTAINERS:
            raise RuntimeError(
                "memtable_impl='sorteddict' requested but the optional "
                "'sortedcontainers' package is not installed. Install it "
                "(pip install sortedcontainers) or use memtable_impl='auto'/"
                "'skiplist'."
            )
        if impl == "skiplist" or (impl == "auto" and not _HAVE_SORTEDCONTAINERS):
            self._d = SkipList(seed=seed)
            self.impl = "skiplist"
        else:
            self._d = SortedDict()
            self.impl = "sorteddict"
        self.approx_bytes = 0

    def put(self, key, seqno, op, value, expire_at=None):
        prev = self._d.get(key)
        new_cost = encoded_size(key, value, expire_at) + _ENTRY_OVERHEAD
        if prev is None:
            self.approx_bytes += new_cost
        else:
            # replace: adjust accounting by value-size delta (including any
            # change in the stored expiration field).
            _, _, old_value, old_expire = prev
            self.approx_bytes += (
                len(value) - len(old_value)
                + (8 if expire_at is not None else 0)
                - (8 if old_expire is not None else 0)
            )
        self._d[key] = (seqno, op, value, expire_at)

    def get(self, key):
        """Return (seqno, op, value, expire_at) or None."""
        return self._d.get(key)

    def __len__(self):
        return len(self._d)

    def __iter__(self):
        """Yield (key, (seqno, op, value, expire_at)) in sorted key order."""
        if self.impl == "skiplist":
            yield from self._d.items()
        else:
            yield from self._d.items()

    def range(self, lo, hi):
        """Yield (key, (seqno, op, value, expire_at)) for keys in [lo, hi),
        sorted."""
        for k in self._d.irange(lo, hi, inclusive=(True, False)):
            yield k, self._d[k]

    def scan_all(self):
        """Yield encoded-style tuples (op, seqno, key, value, expire_at)
        sorted by key, for flushing to an SSTable."""
        for key, (seqno, op, value, expire_at) in self:
            yield op, seqno, key, value, expire_at

    def snapshot(self):
        """Return an independent, stable copy of this memtable's records.

        Bytes keys/values are immutable and tuple records are not mutated in
        place, so copying the ordered map gives a read transaction a fixed
        view even while the live memtable receives later writes.
        """
        snap = MemTable(impl=self.impl)
        for op, seqno, key, value, expire_at in self.scan_all():
            snap.put(key, seqno, op, value, expire_at)
        return snap
