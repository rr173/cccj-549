"""Sampling-round state and round-scoped binary key/value overrides.

The overlay layer is deliberately separate from the formal LSM data:

* ``put``/``delete`` and compaction continue to operate only on formal data.
* A registered batch is a set of immutable ``(key, value)`` pairs with a
  half-open validity interval ``[start_round, end_round)``.  It becomes visible
  when the current round reaches ``start_round`` and disappears when the round
  reaches ``end_round``.
* For one round, the winning value for a key is the active batch with the
  largest ``(start_round, submit_sequence)``.  Thus a later start wins first,
  and two batches with the same start are ordered by registration order.

Round advances and batch registrations are appended as CRC-framed records to
``round.log`` and fsync'ed before their API call returns.  Recovery replays only
complete, CRC-valid frames and truncates a torn tail, giving the same
prefix/no-partial-commit guarantee as the main WAL.
"""

import os
import struct
import zlib

from .errors import InvalidRoundError, OverlayError
from .record import OP_PUT
from .sstable import _fsync_dir
from .wal import _full_fsync

ROUND_LOG_NAME = "round.log"

# Frame layout is identical to the main WAL frame: crc32(payload), length,
# payload.  The payload has its own small typed encoding.
_FRAME_HEADER = struct.Struct("<II")
_ROUND_PAYLOAD = struct.Struct("<BQ")          # type, round
_BATCH_HEADER = struct.Struct("<BQQQI")         # type, seq, start, end, n
_PAIR_HEADER = struct.Struct("<II")             # key length, value length

TYPE_ROUND = 1
TYPE_BATCH = 2

# Sequence number used when an overlay is merged in front of formal records.
# It is never persisted in an SSTable/WAL record; it only makes k-way merge
# select the overlay as the newest version for its key.
OVERLAY_SEQNO = (1 << 64) - 1

OVERLAY_MISSING = object()


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def validate_target_round(target, current_round):
    """Validate an explicit advance target.  Round zero is the initial round."""
    if not _is_int(target) or target < 0:
        raise InvalidRoundError("round must be a non-negative integer: %r" % (target,))
    if target < current_round:
        raise InvalidRoundError(
            "round cannot move backwards: current=%d requested=%d"
            % (current_round, target)
        )
    return target


def validate_batch_range(current_round, start_round, end_round):
    """Validate a registration against the round visible at registration."""
    if not _is_int(start_round):
        raise OverlayError("start_round must be an integer: %r" % (start_round,))
    if not _is_int(end_round):
        raise OverlayError("end_round must be an integer: %r" % (end_round,))
    if start_round <= current_round:
        raise OverlayError(
            "start_round=%d must be later than current round=%d"
            % (start_round, current_round)
        )
    if end_round <= start_round:
        raise OverlayError(
            "end_round=%d must be later than start_round=%d"
            % (end_round, start_round)
        )
    return start_round, end_round


def normalize_entries(entries):
    """Normalize a mapping or iterable of ``(key, value)`` pairs.

    The returned tuple preserves caller order for the input batch (priority
    ties are decided by batch submission sequence, not by intra-batch order),
    and duplicate keys inside one batch are rejected.
    """
    if isinstance(entries, (bytes, bytearray, memoryview)):
        raise TypeError(
            "overlay entries must be a mapping or an iterable of "
            "(key, value) pairs, not a single bytes object"
        )

    if isinstance(entries, dict):
        pairs = list(entries.items())
    else:
        try:
            pairs = list(entries)
        except TypeError as exc:
            raise TypeError(
                "overlay entries must be a mapping or an iterable of "
                "(key, value) pairs"
            ) from exc

    if not pairs:
        raise OverlayError("an overlay batch must contain at least one key")

    normalized = []
    seen = set()
    for index, pair in enumerate(pairs):
        try:
            key, value = pair
        except (TypeError, ValueError) as exc:
            raise TypeError(
                "overlay entry %d must be a (key, value) pair" % index
            ) from exc
        if not isinstance(key, (bytes, bytearray, memoryview)):
            raise TypeError("overlay key %d must be bytes" % index)
        if not isinstance(value, (bytes, bytearray, memoryview)):
            raise TypeError("overlay value for key %r must be bytes" % (key,))
        key = bytes(key)
        value = bytes(value)
        if key in seen:
            raise OverlayError(
                "duplicate key in overlay batch: %r" % (key,)
            )
        seen.add(key)
        normalized.append((key, value))

    return tuple(normalized)


def encode_round(round_no):
    return _ROUND_PAYLOAD.pack(TYPE_ROUND, round_no)


def encode_batch(seq, start_round, end_round, entries):
    parts = [
        _BATCH_HEADER.pack(
            TYPE_BATCH, seq, start_round, end_round, len(entries)
        )
    ]
    for key, value in entries:
        parts.append(_PAIR_HEADER.pack(len(key), len(value)))
        parts.append(key)
        parts.append(value)
    return b"".join(parts)


def decode_payload(payload):
    """Decode one complete metadata payload.  Raises ValueError on bad data."""
    if not payload:
        raise ValueError("empty round-log payload")
    kind = payload[0]
    if kind == TYPE_ROUND:
        if len(payload) < _ROUND_PAYLOAD.size:
            raise ValueError("short round payload")
        _, round_no = _ROUND_PAYLOAD.unpack_from(payload, 0)
        return ("round", round_no)

    if kind == TYPE_BATCH:
        if len(payload) < _BATCH_HEADER.size:
            raise ValueError("short batch header")
        _, seq, start, end, count = _BATCH_HEADER.unpack_from(payload, 0)
        pos = _BATCH_HEADER.size
        entries = []
        for _ in range(count):
            if pos + _PAIR_HEADER.size > len(payload):
                raise ValueError("short pair header")
            klen, vlen = _PAIR_HEADER.unpack_from(payload, pos)
            pos += _PAIR_HEADER.size
            end_pos = pos + klen + vlen
            if end_pos > len(payload):
                raise ValueError("short pair body")
            key = bytes(payload[pos:pos + klen])
            value = bytes(payload[pos + klen:end_pos])
            entries.append((key, value))
            pos = end_pos
        if pos != len(payload):
            raise ValueError("trailing bytes in batch payload")
        return ("batch", seq, start, end, entries)

    raise ValueError("unknown round-log record type %r" % (kind,))


def _truncate_file(path, offset):
    fd = os.open(path, os.O_RDWR)
    try:
        os.ftruncate(fd, offset)
        _full_fsync(fd)
    finally:
        os.close(fd)


class RoundLog:
    """Append-only CRC-framed metadata log with torn-tail recovery."""

    def __init__(self, path, sync=True):
        self.path = path
        self.sync = sync
        self._fd = os.open(
            path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644
        )
        # Make creation of the log directory entry durable as well.  This is
        # cheap because round metadata writes are infrequent.
        _fsync_dir(os.path.dirname(path) or ".")

    def _write_all(self, data):
        view = memoryview(data)
        while view:
            written = os.write(self._fd, view)
            if written <= 0:
                raise OSError("short write to round log: %s" % self.path)
            view = view[written:]

    def append_payload(self, payload):
        frame = _FRAME_HEADER.pack(
            zlib.crc32(payload) & 0xFFFFFFFF, len(payload)
        ) + payload
        self._write_all(frame)
        if self.sync:
            _full_fsync(self._fd)
        return len(frame)

    def close(self):
        if getattr(self, "_fd", None) is not None:
            fd = self._fd
            self._fd = None
            os.close(fd)

    @staticmethod
    def recover(path):
        """Return ``(current_round, batches, next_sequence)``."""
        if not os.path.exists(path):
            return 0, [], 1

        with open(path, "rb") as f:
            data = f.read()

        pos = 0
        size = len(data)
        good_offset = 0
        current_round = 0
        batches = []
        next_seq = 1

        while pos < size:
            if pos + _FRAME_HEADER.size > size:
                break
            crc, payload_len = _FRAME_HEADER.unpack_from(data, pos)
            body_start = pos + _FRAME_HEADER.size
            body_end = body_start + payload_len
            if body_end > size:
                break
            payload = data[body_start:body_end]
            if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                break
            try:
                decoded = decode_payload(payload)
            except ValueError:
                break

            # The frame is fully present and valid; only now advance the
            # truncation point.  A crash inside this frame leaves it in place
            # and recovery removes it as a torn/non-commit tail.
            good_offset = body_end
            pos = body_end

            if decoded[0] == "round":
                current_round = decoded[1]
            else:
                _, seq, start, end, entries = decoded
                batches.append(OverlayBatch(seq, start, end, entries))
                if seq >= next_seq:
                    next_seq = seq + 1

        if good_offset < size:
            try:
                _truncate_file(path, good_offset)
            except OSError:
                pass

        return current_round, batches, next_seq


class OverlayBatch:
    """One registered batch.  Instances are immutable after construction."""

    __slots__ = ("seq", "start_round", "end_round", "entries", "values")

    def __init__(self, seq, start_round, end_round, entries):
        self.seq = seq
        self.start_round = start_round
        self.end_round = end_round
        self.entries = tuple(entries)
        self.values = dict(self.entries)

    @property
    def batch_id(self):
        return self.seq

    def active_at(self, round_no):
        return self.start_round <= round_no < self.end_round


class RoundOverlayStore:
    """In-memory round/overlay state plus its durable append log.

    The log file is created lazily by the first round/overlay mutation.  An
    ordinary database that never uses rounds therefore keeps exactly the old
    on-disk file set until a feature operation is requested.
    """

    def __init__(self, path, sync=True):
        current_round, batches, next_seq = RoundLog.recover(path)
        self.path = path
        self.sync = sync
        self.current_round = current_round
        self.batches = batches
        self._next_seq = next_seq
        self._log = None

    def _ensure_log(self):
        if self._log is None:
            self._log = RoundLog(self.path, sync=self.sync)
        return self._log

    def advance(self, target_round):
        self._ensure_log().append_payload(encode_round(target_round))
        self.current_round = target_round

    def register(self, entries, start_round, end_round):
        seq = self._next_seq
        self._next_seq += 1
        self._ensure_log().append_payload(
            encode_batch(seq, start_round, end_round, entries)
        )
        batch = OverlayBatch(seq, start_round, end_round, entries)
        self.batches.append(batch)
        return seq

    def close(self):
        if self._log is not None:
            self._log.close()
            self._log = None


def overlay_get(batches, round_no, key):
    """Return the winning overlay value, or OVERLAY_MISSING if none active."""
    best_rank = None
    best_value = OVERLAY_MISSING
    for batch in batches:
        if not batch.active_at(round_no):
            continue
        value = batch.values.get(key, OVERLAY_MISSING)
        if value is OVERLAY_MISSING:
            continue
        rank = (batch.start_round, batch.seq)
        if best_rank is None or rank > best_rank:
            best_rank = rank
            best_value = value
    return best_value


def overlay_winners(batches, round_no, lo=None, hi=None):
    """Return all winning ``(key, value)`` pairs in byte-key range.

    The result is sorted by raw bytes key order and contains one entry per
    overlaid key.  Range bounds use the same half-open ``[lo, hi)`` convention
    as ``DB.scan``.
    """
    best_rank = {}
    winners = {}
    for batch in batches:
        if not batch.active_at(round_no):
            continue
        rank = (batch.start_round, batch.seq)
        for key, value in batch.entries:
            if lo is not None and key < lo:
                continue
            if hi is not None and key >= hi:
                continue
            old_rank = best_rank.get(key)
            if old_rank is None or rank > old_rank:
                best_rank[key] = rank
                winners[key] = value
    return sorted(winners.items(), key=lambda item: item[0])


def overlay_record_iter(items):
    """Yield overlay pairs as merge records with maximal recency."""
    for key, value in items:
        yield OP_PUT, OVERLAY_SEQNO, key, value
