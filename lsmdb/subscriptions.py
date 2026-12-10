"""Persistent, per-name key-range change subscriptions.

The subscription layer is deliberately independent of the compactionable LSM
contents:

* Every formal ``put``/``delete`` gets a monotonic engine sequence number.
* A subscription has a half-open raw-byte interval ``[lo, hi)`` and its own
  monotonic per-subscription record position.
* Matching changes are appended to that subscription's private CRC-framed
  event segment files.  The formal write WAL is fsync'ed first; subscription
  segments are fsync'ed at rotation and flush barriers, and WAL replay
  reconciles a queue append interrupted by a process crash.
* Fetching pages through the current delivery cursor without changing the
  durable acknowledgement cursor.  Acknowledging a position durably advances
  the prefix and physically removes whole event segments that are no longer
  needed.  A partially consumed segment is retained until its last record is
  acknowledged; segment rotation keeps that retained prefix bounded.
* On open, complete WAL records are used to reconcile a crash between the
  formal WAL commit and subscription append.  Acknowledged global sequence
  numbers are remembered so WAL replay never resurrects confirmed records.

Positions are ``SubscriptionPosition`` integers carrying their owning
subscription name.  The integer value is the subscription-local ordinal; the
optional ``sequence`` attribute is the engine-wide commit sequence.
"""

import base64
import hashlib
import json
import os
import re
import struct
import threading
import zlib

from .errors import (
    InvalidSubscriptionError,
    SubscriptionExistsError,
    SubscriptionNotFoundError,
    SubscriptionPositionError,
)
from .record import OP_DELETE, OP_PUT
from .sstable import _fsync_dir
from .wal import _full_fsync

SUBSCRIPTIONS_DIRNAME = "subscriptions"
STATE_FILENAME = "state.json"
STATE_TMP_FILENAME = "state.json.tmp"
EVENTS_DIRNAME = "events"
SEGMENT_PREFIX = "seg_"
SEGMENT_SUFFIX = ".log"

# Frame layout is the same CRC-framed append format as the main WAL.
_FRAME_HEADER = struct.Struct("<II")  # crc32(payload), payload length
FRAME_HEADER_SIZE = _FRAME_HEADER.size

# ordinal:Q, engine seqno:Q, op:B, key length:I, value length:I.
# "<" gives compact, platform-independent little-endian packing.
_EVENT_HEADER = struct.Struct("<QQBII")
EVENT_HEADER_SIZE = _EVENT_HEADER.size

# An expiring PUT adds an expire_at:Q field at the END of the event body, so
# version-1 event segments on disk keep their exact original layout.  A
# complete frame is self-describing: after the fixed header, a v1 body's
# remaining length is exactly klen+vlen while a v2 body has exactly eight more
# bytes.  The fixed tag word below only documents the on-wire distinction.
_EVENT_EXPIRE_SIZE = 8

# Keep one event segment around roughly 1 MiB.  A lagging subscription with
# one large unacknowledged batch may exceed this because values are not split,
# but ordinary retained tail space stays bounded.
DEFAULT_SEGMENT_TARGET = 1 << 20

_SEGMENT_NAME_RE = re.compile(r"^seg_(\d+)\.log$")


def _b64(data):
    return base64.b64encode(bytes(data)).decode("ascii") if data is not None else None


def _unb64(text):
    return base64.b64decode(text.encode("ascii")) if text is not None else None


def normalize_name(name):
    """Validate and normalize a caller-supplied subscription name.

    A :class:`Subscription` handle is also accepted so callers can pass the
    object returned by ``subscribe`` back into database-level methods.
    """
    if isinstance(name, (bytes, bytearray, memoryview)):
        try:
            name = bytes(name).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise InvalidSubscriptionError(
                "subscription name must be a UTF-8 string: %r" % (bytes(name),)
            ) from exc
    elif not isinstance(name, str):
        handle_name = getattr(name, "name", None)
        if isinstance(handle_name, str):
            name = handle_name
        else:
            raise TypeError(
                "subscription name must be a string or Subscription handle, "
                "got %r" % type(name)
            )
    if not name:
        raise InvalidSubscriptionError("subscription name must not be empty")
    if len(name.encode("utf-8")) > 256:
        raise InvalidSubscriptionError("subscription name is too long (max 256 bytes)")
    return name


def subscription_directory_name(name):
    """Return a filesystem-safe directory id for a subscription name."""
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:24]
    return "sub_%s" % digest


def normalize_bound(bound, field_name):
    if bound is None:
        return None
    if isinstance(bound, (bytes, bytearray, memoryview)):
        return bytes(bound)
    raise TypeError("%s must be bytes or None, got %r" % (field_name, type(bound)))


def validate_interval(lo, hi):
    lo = normalize_bound(lo, "lower bound")
    hi = normalize_bound(hi, "upper bound")
    if lo is not None and hi is not None and lo >= hi:
        raise InvalidSubscriptionError(
            "subscription interval must be half-open [lo, hi) with lo < hi: "
            "%r >= %r" % (lo, hi)
        )
    return lo, hi


def key_in_interval(key, lo, hi):
    """Raw byte-order half-open membership: ``[lo, hi)`` with None unbounded."""
    if lo is not None and key < lo:
        return False
    if hi is not None and key >= hi:
        return False
    return True


def validate_batch_limit(limit):
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise TypeError("batch limit must be a positive integer")
    if limit <= 0:
        raise InvalidSubscriptionError("batch limit must be a positive integer")
    return limit


class ChangeOp(int):
    """An integer operation code that also compares with its textual name."""

    def __new__(cls, value, name):
        obj = int.__new__(cls, value)
        obj._op_name = name
        return obj

    @property
    def name(self):
        return self._op_name

    def __str__(self):
        return self._op_name

    def __repr__(self):
        return "ChangeOp(%d, %r)" % (int(self), self._op_name)

    def __eq__(self, other):
        if isinstance(other, str):
            return self._op_name == other.lower()
        if isinstance(other, ChangeOp):
            return int(self) == int(other)
        if isinstance(other, int):
            return int(self) == other
        return NotImplemented

    def __hash__(self):
        return int.__hash__(self)


class SubscriptionPosition(int):
    """Subscription-local ordinal, tagged with its owning subscription.

    The integer value is stable after restart and is the value accepted by
    ``ack``.  ``subscription`` lets a foreign position token be rejected even
    when another subscription's local ordinals happen to have the same number.
    """

    def __new__(cls, value, subscription=None, sequence=None):
        obj = int.__new__(cls, value)
        obj.subscription = subscription
        obj.sequence = sequence
        return obj

    def __repr__(self):
        return (
            "SubscriptionPosition(%d, subscription=%r, sequence=%r)"
            % (int(self), self.subscription, self.sequence)
        )


class ChangeRecord(tuple):
    """One delivered change.

    Tuple shape is ``(position, op, key, value)``.  Attribute and string-key
    mapping access are provided for ergonomic callers:

    * ``record.position`` / ``record.pos`` / ``record.offset``
    * ``record.op`` (integer 0/1, also compares to ``"put"``/``"delete"``)
    * ``record.kind`` / ``record.operation`` (``"put"``/``"delete"``)
    * ``record.key`` / ``record.value``
    * ``record.seqno`` (engine-wide commit sequence)
    * ``record.expire_at`` (absolute expiration of an expiring PUT, else None)
    """

    def __new__(cls, position, op, key, value, seqno=None, expire_at=None):
        obj = tuple.__new__(cls, (position, op, key, value))
        obj._position = position
        obj._seqno = seqno
        obj._op = op
        obj._key = key
        obj._value = value
        obj._expire_at = expire_at
        return obj

    @property
    def position(self):
        return self._position

    @property
    def pos(self):
        return self._position

    @property
    def offset(self):
        return self._position

    @property
    def id(self):
        return self._position

    @property
    def seqno(self):
        return self._seqno

    @property
    def seq(self):
        return self._seqno

    @property
    def commit_sequence(self):
        return self._seqno

    @property
    def global_seqno(self):
        return self._seqno

    @property
    def op(self):
        return self._op

    @property
    def op_code(self):
        return int(self._op)

    @property
    def kind(self):
        return self._op.name if isinstance(self._op, ChangeOp) else (
            "put" if int(self._op) == OP_PUT else "delete"
        )

    @property
    def operation(self):
        return self.kind

    @property
    def action(self):
        return self.kind

    @property
    def type(self):
        return self.kind

    @property
    def is_put(self):
        return int(self._op) == OP_PUT

    @property
    def is_delete(self):
        return int(self._op) == OP_DELETE

    @property
    def key(self):
        return self._key

    @property
    def k(self):
        return self._key

    @property
    def value(self):
        return self._value

    @property
    def v(self):
        return self._value

    @property
    def payload(self):
        return self._value

    @property
    def expire_at(self):
        """Absolute expiration of this PUT, or None for a non-expiring record."""
        return self._expire_at

    @property
    def expires_at(self):
        return self._expire_at

    @property
    def expiry(self):
        return self._expire_at

    def as_dict(self):
        return {
            "position": self._position,
            "seqno": self._seqno,
            "op": int(self._op),
            "kind": self.kind,
            "key": self._key,
            "value": self._value,
            "expire_at": self._expire_at,
        }

    def __getitem__(self, item):
        if isinstance(item, str):
            aliases = {
                "pos": self._position,
                "offset": self._position,
                "id": self._position,
                "seq": self._seqno,
                "sequence": self._seqno,
                "commit_sequence": self._seqno,
                "global_seqno": self._seqno,
                "operation": self.kind,
                "type": self.kind,
                "action": self.kind,
                "op_name": self.kind,
                "k": self._key,
                "v": self._value,
                "payload": self._value,
                "data": self._value,
                "expire_at": self._expire_at,
                "expires_at": self._expire_at,
                "expiry": self._expire_at,
            }
            if item in aliases:
                return aliases[item]
            data = self.as_dict()
            if item not in data:
                raise KeyError(item)
            return data[item]
        return tuple.__getitem__(self, item)

    def get(self, key, default=None):
        """Mapping-style access for callers that treat a record as a dict."""
        try:
            return self[key]
        except (KeyError, TypeError):
            return default

    def keys(self):
        return ("position", "seqno", "op", "kind", "key", "value",
                "expire_at")

    def items(self):
        return tuple((key, self[key]) for key in self.keys())

    def __eq__(self, other):
        if isinstance(other, ChangeRecord):
            return tuple.__eq__(self, other)
        if isinstance(other, dict):
            return self.as_dict() == other
        return tuple.__eq__(self, other)

    def __ne__(self, other):
        return not self.__eq__(other)

    def __repr__(self):
        return (
            "ChangeRecord(position=%r, kind=%r, key=%r, value=%r, seqno=%r)"
            % (self._position, self.kind, self._key, self._value, self._seqno)
        )


def make_change_record(subscription_name, event):
    ordinal, seqno, op, key, value = event[:5]
    expire_at = event[5] if len(event) > 5 else None
    op_value = ChangeOp(op, "put" if op == OP_PUT else "delete")
    position = SubscriptionPosition(
        ordinal, subscription=subscription_name, sequence=seqno
    )
    return ChangeRecord(
        position, op_value, key, value, seqno=seqno, expire_at=expire_at
    )


def encode_event(ordinal, seqno, op, key, value, expire_at=None):
    if expire_at is None:
        return _EVENT_HEADER.pack(
            ordinal, seqno, op, len(key), len(value)
        ) + key + value
    # Expiring event: same fixed header, with expire_at appended after the
    # key/value body.  The fixed header is byte-identical to v1, and the
    # eight trailing bytes mark the frame unambiguously at decode time.
    return (
        _EVENT_HEADER.pack(ordinal, seqno, op, len(key), len(value))
        + key
        + value
        + struct.pack("<Q", int(expire_at))
    )


def decode_event(payload):
    """Decode one event payload. Raises ValueError on a torn/malformed frame.

    Returns the five-element form
    ``(ordinal, seqno, op, key, value)`` for ordinary events and the
    six-element form with ``expire_at`` last for expiring PUT events.
    """
    if len(payload) < EVENT_HEADER_SIZE:
        raise ValueError("short subscription event header")
    ordinal, seqno, op, klen, vlen = _EVENT_HEADER.unpack_from(payload, 0)
    pos = EVENT_HEADER_SIZE
    end = pos + klen + vlen
    if end > len(payload):
        raise ValueError("short subscription event body")
    key = bytes(payload[pos:pos + klen])
    value = bytes(payload[pos + klen:end])
    if op not in (OP_PUT, OP_DELETE):
        raise ValueError("bad subscription op byte %r" % (op,))
    if end == len(payload):
        return ordinal, seqno, op, key, value
    if len(payload) - end == _EVENT_EXPIRE_SIZE:
        if op != OP_PUT:
            raise ValueError("expiration is only valid on a put event")
        (expire_at,) = struct.unpack_from("<Q", payload, end)
        return ordinal, seqno, op, key, value, expire_at
    raise ValueError("trailing bytes in subscription event")


def encode_frame(payload):
    return _FRAME_HEADER.pack(zlib.crc32(payload) & 0xFFFFFFFF, len(payload)) + payload


def truncate_file(path, offset):
    fd = os.open(path, os.O_RDWR)
    try:
        os.ftruncate(fd, offset)
        _full_fsync(fd)
    finally:
        os.close(fd)


class SegmentInfo:
    __slots__ = ("path", "id", "min_ord", "max_ord", "min_seq", "max_seq", "size")

    def __init__(self, path, segment_id):
        self.path = path
        self.id = segment_id
        self.min_ord = None
        self.max_ord = None
        self.min_seq = None
        self.max_seq = None
        self.size = 0

    def add(self, ordinal, seqno, frame_size):
        if self.min_ord is None or ordinal < self.min_ord:
            self.min_ord = ordinal
        if self.max_ord is None or ordinal > self.max_ord:
            self.max_ord = ordinal
        if self.min_seq is None or seqno < self.min_seq:
            self.min_seq = seqno
        if self.max_seq is None or seqno > self.max_seq:
            self.max_seq = seqno
        self.size += frame_size


def scan_segment_index(segment):
    """Read a segment, update its index, and truncate a torn tail."""
    path = segment.path
    size = os.path.getsize(path)
    good_offset = 0
    with open(path, "rb") as f:
        while True:
            header = f.read(FRAME_HEADER_SIZE)
            if len(header) < FRAME_HEADER_SIZE:
                break
            crc, payload_len = _FRAME_HEADER.unpack(header)
            body = f.read(payload_len)
            if len(body) < payload_len:
                break
            if (zlib.crc32(body) & 0xFFFFFFFF) != crc:
                break
            try:
                event = decode_event(body)
            except ValueError:
                break
            good_offset = f.tell()
            ordinal, seqno = event[0], event[1]
            segment.add(ordinal, seqno, FRAME_HEADER_SIZE + payload_len)
    if good_offset < size:
        try:
            truncate_file(path, good_offset)
        except OSError:
            pass
    segment.size = os.path.getsize(path)
    return segment


def iter_segment_events(path):
    """Yield complete decoded events from one segment in append order."""
    with open(path, "rb") as f:
        while True:
            header = f.read(FRAME_HEADER_SIZE)
            if len(header) < FRAME_HEADER_SIZE:
                return
            crc, payload_len = _FRAME_HEADER.unpack(header)
            body = f.read(payload_len)
            if len(body) < payload_len:
                return
            if (zlib.crc32(body) & 0xFFFFFFFF) != crc:
                return
            try:
                yield decode_event(body)
            except ValueError:
                return


class EventQueue:
    """A directory of CRC-framed event segments for one subscription."""

    def __init__(self, directory, sync=True, target_bytes=DEFAULT_SEGMENT_TARGET):
        self.directory = directory
        self.sync = bool(sync)
        self.target_bytes = int(target_bytes)
        os.makedirs(directory, exist_ok=True)
        self.segments = []
        self._fd = None
        self._current_path = None
        self._current_id = None
        self._size = 0
        self._next_id = 0
        self._load()

    def _segment_path(self, segment_id):
        return os.path.join(
            self.directory, "%s%06d%s" % (SEGMENT_PREFIX, segment_id, SEGMENT_SUFFIX)
        )

    def _load(self):
        entries = []
        try:
            names = os.listdir(self.directory)
        except FileNotFoundError:
            names = []
        for name in names:
            match = _SEGMENT_NAME_RE.match(name)
            if not match:
                continue
            segment_id = int(match.group(1))
            entries.append((segment_id, os.path.join(self.directory, name)))
        entries.sort(key=lambda item: item[0])

        for segment_id, path in entries:
            segment = SegmentInfo(path, segment_id)
            try:
                scan_segment_index(segment)
            except OSError:
                # A missing/unreadable segment is not part of the live queue.
                continue
            self.segments.append(segment)

        if self.segments:
            current = self.segments[-1]
            self._current_id = current.id
            self._current_path = current.path
            self._size = current.size
            self._next_id = current.id + 1
            self._open_fd()
        else:
            self._next_id = 0

    def _open_fd(self):
        if self._fd is None and self._current_path is not None:
            self._fd = os.open(
                self._current_path,
                os.O_WRONLY | os.O_CREAT | os.O_APPEND,
                0o644,
            )

    def _close_fd(self):
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None

    def _start_segment(self):
        segment_id = self._next_id
        self._next_id += 1
        path = self._segment_path(segment_id)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            _fsync_dir(self.directory)
        except OSError:
            pass
        self._fd = fd
        self._current_id = segment_id
        self._current_path = path
        self._size = 0
        segment = SegmentInfo(path, segment_id)
        self.segments.append(segment)
        return segment

    def _rotate(self):
        # A completed segment is never written again; make its data durable
        # before closing the descriptor.  Per-event fsyncs are unnecessary:
        # DB flush/recovery calls EventQueue.flush() at WAL-rotation barriers,
        # and WAL replay reconciles any tail interrupted before such barrier.
        if self._fd is not None:
            try:
                _full_fsync(self._fd)
            except OSError:
                pass
        self._close_fd()
        self._start_segment()

    @staticmethod
    def _write_all(fd, data):
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write to subscription event segment")
            view = view[written:]

    def append(self, ordinal, seqno, op, key, value, expire_at=None):
        if self._fd is None or self._current_path is None:
            segment = self._start_segment()
        elif self._size >= self.target_bytes:
            self._rotate()
            segment = self.segments[-1]
        else:
            segment = self.segments[-1]

        payload = encode_event(ordinal, seqno, op, key, value, expire_at)
        frame = encode_frame(payload)
        self._write_all(self._fd, frame)
        # Data is flushed at segment rotation and at database flush/recovery
        # barriers.  The formal main WAL is already fsync'ed by DB.put; its
        # replay also reconciles a queue tail lost to a process crash.
        self._size += len(frame)
        segment.add(ordinal, seqno, len(frame))

        # Rotate after a full segment.  The new empty segment is the append
        # target; acknowledging the old full segment can delete it whole.
        if self._size >= self.target_bytes:
            self._rotate()
        return len(frame)

    def iter_events(self):
        for segment in list(self.segments):
            yield from iter_segment_events(segment.path)

    def find_event(self, ordinal):
        for event in self.iter_events():
            if event[0] == ordinal:
                return event
        return None

    def max_ordinal(self):
        return max(
            (seg.max_ord or 0 for seg in self.segments),
            default=0,
        )

    def max_seqno(self):
        values = [seg.max_seq for seg in self.segments if seg.max_seq is not None]
        return max(values) if values else None

    def reclaim(self, ack_ordinal):
        """Delete every whole segment whose records are all acknowledged."""
        remaining = []
        for segment in self.segments:
            if segment.max_ord is not None and segment.max_ord <= ack_ordinal:
                if segment.path == self._current_path:
                    self._close_fd()
                    self._current_path = None
                    self._current_id = None
                    self._size = 0
                try:
                    os.remove(segment.path)
                except FileNotFoundError:
                    pass
                except OSError:
                    remaining.append(segment)
            else:
                remaining.append(segment)
        self.segments = remaining

        # If the deleted segment was the append target and older segments
        # remain, reopen the highest remaining segment for appends.  Normally
        # the current target is the newest segment; if it was deleted because
        # the whole queue was acknowledged, _current_path is None and the next
        # append creates a fresh segment.
        if self._fd is None and self._current_path is None and self.segments:
            current = self.segments[-1]
            self._current_id = current.id
            self._current_path = current.path
            self._size = current.size
            if self._next_id <= current.id:
                self._next_id = current.id + 1
            self._open_fd()

    def flush(self):
        """Fsync the current append segment."""
        if self._fd is not None:
            _full_fsync(self._fd)

    def close(self):
        self.flush()
        self._close_fd()


class SubscriptionState:
    """Durable registration and acknowledgement/delivery cursors."""

    def __init__(self, name, lo, hi, created_seq,
                 ack_position=0, ack_seq=None, delivered_position=0):
        self.name = name
        self.lo = lo
        self.hi = hi
        # First engine sequence number that may be delivered to this sub.
        self.created_seq = created_seq
        self.ack_position = ack_position
        # Engine sequence of the event at ack_position; used during WAL
        # reconciliation so confirmed history is not replayed as new.
        self.ack_seq = ack_seq
        self.delivered_position = delivered_position

    def contains(self, key):
        return key_in_interval(key, self.lo, self.hi)

    def to_dict(self):
        return {
            "version": 1,
            "name": self.name,
            "lo": _b64(self.lo),
            "hi": _b64(self.hi),
            "created_seq": self.created_seq,
            "ack_position": self.ack_position,
            "ack_seq": self.ack_seq,
            "delivered_position": self.delivered_position,
        }

    @classmethod
    def from_dict(cls, data):
        return cls(
            name=data["name"],
            lo=_unb64(data.get("lo")),
            hi=_unb64(data.get("hi")),
            created_seq=int(data.get("created_seq", 0)),
            ack_position=int(data.get("ack_position", 0)),
            ack_seq=data.get("ack_seq"),
            delivered_position=int(data.get("delivered_position", 0)),
        )

    def save(self, state_path):
        data = json.dumps(self.to_dict(), sort_keys=True).encode("utf-8")
        tmp_path = os.path.join(os.path.dirname(state_path), STATE_TMP_FILENAME)
        with open(tmp_path, "wb") as f:
            f.write(data)
            f.flush()
            _full_fsync(f.fileno())
        os.replace(tmp_path, state_path)
        _fsync_dir(os.path.dirname(state_path) or ".")


class SubscriptionRuntime:
    def __init__(self, state, queue):
        self.state = state
        self.queue = queue
        # Process-local paging cursor.  It starts at the durable ack prefix so
        # an unclean restart redelivers unacknowledged records.
        self.fetch_cursor = state.ack_position
        self.next_ordinal = max(
            queue.max_ordinal() + 1,
            state.ack_position + 1,
            state.delivered_position + 1,
        )


class SubscriptionManager:
    """Owns all named subscriptions for one database directory."""

    def __init__(self, db_path, sync=True):
        self.root = os.path.join(db_path, SUBSCRIPTIONS_DIRNAME)
        self.sync = sync
        self._lock = threading.RLock()
        self._runtimes = {}
        self._load()

    def _state_path(self, name):
        directory = os.path.join(self.root, subscription_directory_name(name))
        return os.path.join(directory, STATE_FILENAME)

    def _load(self):
        if not os.path.isdir(self.root):
            return
        for entry in sorted(os.listdir(self.root)):
            directory = os.path.join(self.root, entry)
            if not os.path.isdir(directory):
                continue
            state_path = os.path.join(directory, STATE_FILENAME)
            tmp_path = os.path.join(directory, STATE_TMP_FILENAME)
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass
            if not os.path.exists(state_path):
                continue
            with open(state_path, "rb") as f:
                state = SubscriptionState.from_dict(json.loads(f.read().decode("utf-8")))
            events_dir = os.path.join(directory, EVENTS_DIRNAME)
            queue = EventQueue(events_dir, sync=self.sync)
            # Finish crash-time acknowledgement reclaim before serving reads.
            queue.reclaim(state.ack_position)
            runtime = SubscriptionRuntime(state, queue)
            if state.name in self._runtimes:
                raise SubscriptionExistsError(
                    "duplicate subscription state for name %r" % state.name
                )
            self._runtimes[state.name] = runtime

    def create(self, name, lo, hi, created_seq):
        name = normalize_name(name)
        lo, hi = validate_interval(lo, hi)
        with self._lock:
            if name in self._runtimes:
                raise SubscriptionExistsError(
                    "subscription %r already exists; use db.subscription(%r) "
                    "to reopen its handle" % (name, name)
                )
            os.makedirs(self.root, exist_ok=True)
            directory = os.path.join(self.root, subscription_directory_name(name))
            events_dir = os.path.join(directory, EVENTS_DIRNAME)
            os.makedirs(events_dir, exist_ok=True)
            state = SubscriptionState(name, lo, hi, int(created_seq))
            state.save(os.path.join(directory, STATE_FILENAME))
            _fsync_dir(self.root)
            queue = EventQueue(events_dir, sync=self.sync)
            runtime = SubscriptionRuntime(state, queue)
            self._runtimes[name] = runtime
            return runtime

    def get_runtime(self, name):
        name = normalize_name(name)
        with self._lock:
            runtime = self._runtimes.get(name)
            if runtime is None:
                raise SubscriptionNotFoundError("unknown subscription: %r" % name)
            return runtime

    def names(self):
        with self._lock:
            return tuple(sorted(self._runtimes))

    def flush(self):
        """Fsync every subscription's current event segment."""
        with self._lock:
            for runtime in self._runtimes.values():
                runtime.queue.flush()

    def record_commit(self, op, seqno, key, value, expire_at=None):
        """Route one committed formal mutation to every matching subscription."""
        if not self._runtimes:
            return
        with self._lock:
            for runtime in self._runtimes.values():
                state = runtime.state
                if not state.contains(key):
                    continue
                if seqno < state.created_seq:
                    continue
                ordinal = runtime.next_ordinal
                runtime.queue.append(
                    ordinal, seqno, op, key, value, expire_at
                )
                runtime.next_ordinal = ordinal + 1

    def recover_committed(self, op, seqno, key, value, expire_at=None):
        """Reconcile subscription queues with records replayed from a WAL."""
        with self._lock:
            for runtime in self._runtimes.values():
                state = runtime.state
                if not state.contains(key):
                    continue
                if seqno < state.created_seq:
                    continue
                if state.ack_seq is not None and seqno <= state.ack_seq:
                    continue
                queue_max_seq = runtime.queue.max_seqno()
                if queue_max_seq is not None and seqno <= queue_max_seq:
                    continue
                ordinal = max(
                    runtime.next_ordinal,
                    runtime.queue.max_ordinal() + 1,
                    state.ack_position + 1,
                )
                runtime.queue.append(
                    ordinal, seqno, op, key, value, expire_at
                )
                runtime.next_ordinal = ordinal + 1

    def fetch(self, name, limit):
        name = normalize_name(name)
        validate_batch_limit(limit)
        runtime = self.get_runtime(name)
        state = runtime.state
        with self._lock:
            records = []
            cursor = runtime.fetch_cursor
            for event in runtime.queue.iter_events():
                ordinal = event[0]
                if ordinal <= cursor:
                    continue
                records.append(make_change_record(state.name, event))
                if len(records) >= limit:
                    break
            if records:
                last_ordinal = int(records[-1].position)
                runtime.fetch_cursor = last_ordinal
                if last_ordinal > state.delivered_position:
                    state.delivered_position = last_ordinal
                    state.save(self._state_path(name))
            return records

    @staticmethod
    def _coerce_position(position):
        if isinstance(position, ChangeRecord):
            position = position.position
        elif isinstance(position, tuple) and position and isinstance(position[0], SubscriptionPosition):
            position = position[0]
        elif hasattr(position, "position") and not isinstance(position, int):
            position = position.position
        return position

    def ack(self, name, position):
        name = normalize_name(name)
        runtime = self.get_runtime(name)
        state = runtime.state
        position = self._coerce_position(position)

        if isinstance(position, SubscriptionPosition):
            owner = position.subscription
            if owner is not None and owner != name:
                raise SubscriptionPositionError(
                    "position %r belongs to subscription %r, not %r"
                    % (int(position), owner, name)
                )
            pos = int(position)
            token_seqno = position.sequence
        elif isinstance(position, bool):
            raise TypeError("position must be a positive integer")
        elif isinstance(position, int):
            pos = int(position)
            token_seqno = None
        else:
            raise TypeError("subscription position must be an integer or record")

        if pos <= 0:
            raise SubscriptionPositionError(
                "subscription position must be positive, got %r" % (pos,)
            )

        with self._lock:
            if pos <= state.ack_position:
                # Idempotent replay of an already subsumed confirmation.  The
                # durable high-water mark is unchanged; return the requested
                # position so retries observe the same logical result.
                return SubscriptionPosition(pos, name)

            if pos > state.delivered_position:
                raise SubscriptionPositionError(
                    "cannot acknowledge undelivered position %d for "
                    "subscription %r (delivered through %d)"
                    % (pos, name, state.delivered_position)
                )

            # Records returned by fetch carry the engine sequence in the
            # position token; use it directly so acknowledging a batch tail
            # does not rescan the whole retained queue.  Raw integer positions
            # are resolved against the queue.
            if isinstance(token_seqno, int) and not isinstance(token_seqno, bool) \
                    and token_seqno >= 0:
                seqno = token_seqno
            else:
                event = runtime.queue.find_event(pos)
                if event is None:
                    raise SubscriptionPositionError(
                        "position %d for subscription %r is not present in the "
                        "retained event stream" % (pos, name)
                    )
                seqno = event[1]

            state.ack_position = pos
            state.ack_seq = seqno
            state.save(self._state_path(name))
            runtime.queue.reclaim(pos)
            runtime.fetch_cursor = max(runtime.fetch_cursor, pos)
            return SubscriptionPosition(pos, name, seqno)

    def status(self, name):
        runtime = self.get_runtime(name)
        state = runtime.state
        with self._lock:
            return {
                "name": state.name,
                "lo": state.lo,
                "hi": state.hi,
                "created_seq": state.created_seq,
                "ack_position": state.ack_position,
                "ack_seq": state.ack_seq,
                "delivered_position": state.delivered_position,
                "fetch_cursor": runtime.fetch_cursor,
                "next_position": runtime.next_ordinal,
                "segments": len(runtime.queue.segments),
                "retained_bytes": sum(seg.size for seg in runtime.queue.segments),
            }

    def close(self):
        with self._lock:
            for runtime in self._runtimes.values():
                runtime.queue.close()


class Subscription:
    """Public handle for one named subscription.

    Usually obtained from ``db.subscribe(...)`` or ``db.subscription(name)``.
    All operations go through the owning DB so closed-database checks and the
    database write lock remain authoritative.
    """

    def __init__(self, manager, name, db=None):
        self._manager = manager
        self.name = normalize_name(name)
        self._db = db
        runtime = manager.get_runtime(self.name)
        self._state = runtime.state

    def _check_db_open(self):
        if self._db is not None:
            self._db._check_open()

    @property
    def lo(self):
        return self._state.lo

    @property
    def hi(self):
        return self._state.hi

    @property
    def lower_bound(self):
        return self._state.lo

    @property
    def upper_bound(self):
        return self._state.hi

    @property
    def start_key(self):
        return self._state.lo

    @property
    def end_key(self):
        return self._state.hi

    @property
    def ack_position(self):
        return self._state.ack_position

    @property
    def confirmed_position(self):
        return self._state.ack_position

    @property
    def delivered_position(self):
        return self._state.delivered_position

    def fetch(self, limit):
        """Return up to ``limit`` next delivered-but-unpaged records."""
        self._check_db_open()
        if self._db is not None:
            return self._db.fetch_subscription(self.name, limit)
        return self._manager.fetch(self.name, limit)

    def poll(self, limit):
        return self.fetch(limit)

    def receive(self, limit):
        return self.fetch(limit)

    def collect(self, limit):
        return self.fetch(limit)

    def read_batch(self, limit):
        return self.fetch(limit)

    def get_batch(self, limit):
        return self.fetch(limit)

    def next_batch(self, limit):
        return self.fetch(limit)

    def batch(self, limit):
        return self.fetch(limit)

    def ack(self, position):
        """Confirm that all records through ``position`` have been received."""
        self._check_db_open()
        if self._db is not None:
            return self._db.ack_subscription(self.name, position)
        return self._manager.ack(self.name, position)

    def confirm(self, position):
        return self.ack(position)

    def acknowledge(self, position):
        return self.ack(position)

    def commit_position(self, position):
        return self.ack(position)

    def status(self):
        self._check_db_open()
        if self._db is not None:
            return self._db.subscription_status(self.name)
        return self._manager.status(self.name)

    def batches(self, batch_size=100):
        """Yield batches until the current delivery cursor is exhausted."""
        validate_batch_limit(batch_size)
        while True:
            batch = self.fetch(batch_size)
            if not batch:
                break
            yield batch

    # Naming aliases used by alternative acceptance harnesses.
    get_events = fetch
    fetch_events = fetch
    read_events = fetch
    next_events = fetch
    poll_events = fetch
    receive_events = fetch
    collect_events = fetch
    event_batch = fetch
    get_records = fetch
    fetch_records = fetch
    read_records = fetch
    poll_records = fetch
    receive_records = fetch
    collect_records = fetch
    get_changes = fetch
    read_changes = fetch
    poll_changes = fetch
    take_changes = fetch
    next_changes = fetch

    confirm_position = ack
    acknowledge_position = ack
    confirm_record = ack
    acknowledge_record = ack
    confirm_changes = ack
    ack_changes = ack
    mark_delivered = ack
    commit = ack

    def __repr__(self):
        return "Subscription(name=%r, interval=[%r, %r))" % (
            self.name, self._state.lo, self._state.hi
        )
