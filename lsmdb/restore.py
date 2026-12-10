"""Named restore points and key-range rollback previews.

A *restore point* is a fixed, self-contained copy of the formal key/value data
at the moment it was created.  It is stored in its own immutable SSTables under
``restore_points/<name-hash>/`` and therefore survives compaction, database
close and reopen: the ordinary LSM file set can be rewritten freely without
touching a restore point.  Round-scoped temporary overrides are *not* formal
data and never enter a restore point.

A *rollback preview* compares one restore point with the formal data visible at
preview time over a half-open raw-byte key interval ``[lo, hi)``.  It lists only
the keys that genuinely need to be added, replaced or deleted (equal values are
omitted).  If any successful formal write/delete touches a key in the interval
after the preview's view was captured, confirmation raises a conflict instead
of applying anything.  A successful confirmation writes the whole rollback as
one atomic WAL frame, so a power loss either applies the entire batch or none
of it, and subscription replay observes exactly the same result.

This module contains the durable store and the public value objects; the DB
orchestrates locking, conflict tracking and the actual commit.
"""

import base64
import hashlib
import json
import os
import shutil
import threading

from .bloom import BloomFilter
from .errors import (
    ClosedError,
    InvalidRestorePointError,
    RestorePointExistsError,
    RestorePointNotFoundError,
    RollbackPreviewError,
)
from .record import OP_PUT
from .sstable import SSTableReader, SSTableWriter, _fsync_dir
from .wal import _full_fsync

RESTORE_POINTS_DIRNAME = "restore_points"
META_NAME = "meta.json"
TMP_SUFFIX = ".tmp"
SNAPSHOT_PREFIX = "snap_"

# Missing-value sentinel used by the pure diff helper.
_END = object()


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------
def _b64(data):
    return base64.b64encode(bytes(data)).decode("ascii") if data is not None else None


def _unb64(text):
    return base64.b64decode(text.encode("ascii")) if text is not None else None


def normalize_restore_name(name):
    """Validate and normalize a restore-point name (UTF-8 string)."""
    if isinstance(name, (bytes, bytearray, memoryview)):
        try:
            name = bytes(name).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise InvalidRestorePointError(
                "restore-point name must be UTF-8: %r" % (bytes(name),)
            ) from exc
    elif not isinstance(name, str):
        handle_name = getattr(name, "name", None)
        if isinstance(handle_name, str):
            name = handle_name
        else:
            raise TypeError(
                "restore-point name must be a string, got %r" % type(name)
            )
    if not name:
        raise InvalidRestorePointError("restore-point name must not be empty")
    if len(name.encode("utf-8")) > 256:
        raise InvalidRestorePointError(
            "restore-point name is too long (max 256 bytes)"
        )
    return name


def restore_point_directory_name(name):
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()
    return "rp_%s" % digest


def normalize_rollback_bound(bound, field_name):
    if bound is None:
        return None
    if isinstance(bound, (bytes, bytearray, memoryview)):
        return bytes(bound)
    raise TypeError(
        "%s must be bytes or None, got %r" % (field_name, type(bound))
    )


def validate_rollback_interval(lo, hi):
    """Validate a half-open raw-byte interval ``[lo, hi)``."""
    lo = normalize_rollback_bound(lo, "lower bound")
    hi = normalize_rollback_bound(hi, "upper bound")
    if lo is not None and hi is not None and lo >= hi:
        raise InvalidRestorePointError(
            "rollback interval must be half-open [lo, hi) with lo < hi: "
            "%r >= %r" % (lo, hi)
        )
    return lo, hi


def key_in_rollback_interval(key, lo, hi):
    if lo is not None and key < lo:
        return False
    if hi is not None and key >= hi:
        return False
    return True


# ---------------------------------------------------------------------------
# snapshot writing
# ---------------------------------------------------------------------------
def write_snapshot(directory, records, block_size=4096,
                   target_file_size=8 << 20, bloom_fp_rate=0.01,
                   avg_record_bytes=64):
    """Materialize sorted ``(key, value)`` pairs into snapshot SSTables.

    Records are formal live data only (tombstones have already been dropped).
    Files are written in ascending key order, so their key ranges are disjoint
    and ordered.  Returns ``(files, entry_count)`` where each file descriptor is
    ``{"name", "min", "max", "n"}`` with ``min``/``max`` already base64-encoded
    for JSON.
    """
    files = []
    count = 0
    writer = None
    bloom = None
    index = 0
    est_per_file = max(1, int(target_file_size) // max(1, avg_record_bytes))

    def start():
        nonlocal writer, bloom, index
        path = os.path.join(directory, "%s%06d.sst" % (SNAPSHOT_PREFIX, index))
        index += 1
        writer = SSTableWriter(path, block_size=block_size)
        bloom = BloomFilter.create(est_per_file, bloom_fp_rate)
        return path

    def finish():
        nonlocal writer, bloom
        if writer is None:
            return
        name = os.path.basename(writer.path)
        entry = {
            "name": name,
            "min": _b64(writer.min_key),
            "max": _b64(writer.max_key),
            "n": writer.num_entries,
        }
        writer.finalize(bloom)
        files.append(entry)
        writer = None
        bloom = None

    for key, value in records:
        if writer is None:
            start()
        writer.add(OP_PUT, 0, key, value)
        bloom.add(key)
        count += 1
        if writer._offset >= target_file_size:
            finish()
    finish()
    return files, count


# ---------------------------------------------------------------------------
# restore point (read side)
# ---------------------------------------------------------------------------
class RestorePoint:
    """A fixed, read-only view of the formal data at creation time.

    Obtain one from :meth:`lsmdb.DB.create_restore_point` or reopen it by name
    with :meth:`lsmdb.DB.restore_point`.  Values never change; creating another
    restore point with a used name is rejected.
    """

    def __init__(self, path, meta):
        self.name = meta["name"]
        self.path = path
        self._files = list(meta.get("files", []))
        self._mins = [_unb64(f["min"]) for f in self._files]
        self.entry_count = int(meta.get("entries", 0))
        self.created_seqno = meta.get("seqno")
        self._readers = {}
        self._lock = threading.Lock()
        self._closed = False

    # ---- metadata ------------------------------------------------------
    @property
    def entries(self):
        return self.entry_count

    @property
    def count(self):
        return self.entry_count

    def __len__(self):
        return self.entry_count

    def file_names(self):
        return [f["name"] for f in self._files]

    def bounds(self):
        if not self._files:
            return None, None
        return _unb64(self._files[0]["min"]), _unb64(self._files[-1]["max"])

    def as_dict(self):
        lo, hi = self.bounds()
        return {
            "name": self.name,
            "entries": self.entry_count,
            "created_seqno": self.created_seqno,
            "lo": lo,
            "hi": hi,
        }

    # ---- lifecycle -----------------------------------------------------
    def _check_open(self):
        if self._closed:
            raise ClosedError("restore point %r is closed" % self.name)

    def _reader(self, entry):
        name = entry["name"]
        with self._lock:
            reader = self._readers.get(name)
            if reader is None:
                reader = SSTableReader(os.path.join(self.path, name))
                self._readers[name] = reader
            return reader

    def _close_readers(self):
        with self._lock:
            readers = list(self._readers.values())
            self._readers.clear()
        for reader in readers:
            try:
                reader.close()
            except Exception:
                pass

    def close(self):
        """No-op on the public handle; the owning DB releases file handles."""
        return None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    # ---- reads ---------------------------------------------------------
    @staticmethod
    def _check_key(key):
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("key must be bytes")
        return bytes(key)

    def _file_for(self, key):
        # Files are disjoint and sorted by lower bound; find the rightmost file
        # whose lower bound is <= key, then check its upper bound.
        lo, hi = 0, len(self._mins)
        result = -1
        while lo < hi:
            mid = (lo + hi) // 2
            if self._mins[mid] <= key:
                result = mid
                lo = mid + 1
            else:
                hi = mid
        if result < 0:
            return None
        entry = self._files[result]
        if key > _unb64(entry["max"]):
            return None
        return entry

    def get(self, key, default=None):
        """Return the fixed value for ``key``, or ``default`` if absent."""
        self._check_open()
        key = self._check_key(key)
        entry = self._file_for(key)
        if entry is None:
            return default
        hit = self._reader(entry).get(key)
        if hit is None:
            return default
        _seqno, _op, value = hit
        return value

    def read(self, key, default=None):
        return self.get(key, default)

    def point_get(self, key, default=None):
        return self.get(key, default)

    def __contains__(self, key):
        marker = object()
        return self.get(key, marker) is not marker

    def __getitem__(self, key):
        marker = object()
        value = self.get(key, marker)
        if value is marker:
            raise KeyError(key)
        return value

    def iter_pairs(self, lo=None, hi=None):
        """Yield ``(key, value)`` in raw byte order over ``[lo, hi)``."""
        self._check_open()
        for entry in self._files:
            file_lo = _unb64(entry["min"])
            file_hi = _unb64(entry["max"])
            if hi is not None and file_lo >= hi:
                break
            if lo is not None and file_hi < lo:
                continue
            reader = self._reader(entry)
            for _op, _seqno, key, value in reader.scan(lo, hi):
                yield key, value

    def scan(self, lo=None, hi=None):
        """Yield ``(key, value)`` in raw byte order over ``[lo, hi)``."""
        if lo is not None:
            lo = self._check_key(lo)
        if hi is not None:
            hi = self._check_key(hi)
        return self.iter_pairs(lo, hi)

    range_scan = scan
    items_scan = scan

    def items(self):
        return self.iter_pairs(None, None)

    def keys(self):
        for key, _value in self.iter_pairs(None, None):
            yield key

    def __iter__(self):
        return self.iter_pairs(None, None)

    def __repr__(self):
        return "RestorePoint(name=%r, entries=%d)" % (
            self.name, self.entry_count
        )


# ---------------------------------------------------------------------------
# durable store
# ---------------------------------------------------------------------------
class RestorePointStore:
    """Owns every named restore point in one database directory.

    The directory is created lazily: a database that never uses restore points
    keeps its original on-disk file set.  A restore point is committed by
    atomically renaming a fully written temporary directory into place, so an
    interrupted creation leaves no partial point behind.
    """

    def __init__(self, db_path):
        self.db_path = db_path
        self.root = os.path.join(db_path, RESTORE_POINTS_DIRNAME)
        self._points = {}
        self._reserved = set()
        self._load()

    # ---- load ----------------------------------------------------------
    def _load(self):
        if not os.path.isdir(self.root):
            return
        for entry in sorted(os.listdir(self.root)):
            path = os.path.join(self.root, entry)
            if not os.path.isdir(path):
                continue
            if entry.endswith(TMP_SUFFIX):
                shutil.rmtree(path, ignore_errors=True)
                continue
            meta_path = os.path.join(path, META_NAME)
            if not os.path.exists(meta_path):
                # Interrupted creation that never reached its commit rename.
                shutil.rmtree(path, ignore_errors=True)
                continue
            try:
                with open(meta_path, "rb") as handle:
                    meta = json.loads(handle.read().decode("utf-8"))
                name = normalize_restore_name(meta["name"])
                files = list(meta["files"])
            except (OSError, ValueError, KeyError, TypeError):
                # A corrupt catalog entry cannot serve reads; leave the files
                # untouched but do not register a misleading restore point.
                continue
            meta["name"] = name
            point = RestorePoint(path, meta)
            if name not in self._points:
                self._points[name] = point

    # ---- catalog -------------------------------------------------------
    def names(self):
        return sorted(self._points)

    def has(self, name):
        return normalize_restore_name(name) in self._points

    def get(self, name):
        name = normalize_restore_name(name)
        point = self._points.get(name)
        if point is None:
            raise RestorePointNotFoundError(
                "unknown restore point: %r" % (name,)
            )
        return point

    def __len__(self):
        return len(self._points)

    def __iter__(self):
        for name in self.names():
            yield self._points[name]

    # ---- creation ------------------------------------------------------
    def _final_dir(self, name):
        return os.path.join(self.root, restore_point_directory_name(name))

    def _tmp_dir(self, name):
        return self._final_dir(name) + TMP_SUFFIX

    def reserve(self, name):
        """Reserve a name and a temporary directory for snapshot writing.

        Must be called with the database lock held.  Raises
        :class:`RestorePointExistsError` when the name is already used (or
        another creation currently owns it), which is what makes an existing
        restore point's values immutable.
        """
        name = normalize_restore_name(name)
        if name in self._points or name in self._reserved:
            raise RestorePointExistsError(
                "restore point %r already exists; names are not overwritten"
                % (name,)
            )
        final = self._final_dir(name)
        if os.path.exists(final):
            raise RestorePointExistsError(
                "restore point directory already exists for %r" % (name,)
            )
        tmp = self._tmp_dir(name)
        if os.path.exists(tmp):
            shutil.rmtree(tmp, ignore_errors=True)
        os.makedirs(self.root, exist_ok=True)
        os.makedirs(tmp, exist_ok=True)
        self._reserved.add(name)
        return name, tmp

    def commit(self, name, tmp_dir, files, entry_count, created_seqno):
        """Atomically publish a fully written temporary snapshot directory."""
        meta = {
            "version": 1,
            "name": name,
            "files": files,
            "entries": int(entry_count),
            "seqno": created_seqno,
        }
        meta_path = os.path.join(tmp_dir, META_NAME)
        meta_tmp = meta_path + ".tmp"
        data = json.dumps(meta, sort_keys=True).encode("utf-8")
        with open(meta_tmp, "wb") as handle:
            handle.write(data)
            handle.flush()
            _full_fsync(handle.fileno())
        os.replace(meta_tmp, meta_path)
        _fsync_dir(tmp_dir)

        final = self._final_dir(name)
        try:
            os.replace(tmp_dir, final)
        except OSError as exc:
            raise RestorePointExistsError(
                "could not publish restore point %r: %s" % (name, exc)
            ) from exc
        _fsync_dir(self.root)
        self._reserved.discard(name)
        point = RestorePoint(final, meta)
        self._points[name] = point
        return point

    def abandon(self, name, tmp_dir):
        name = normalize_restore_name(name)
        self._reserved.discard(name)
        shutil.rmtree(tmp_dir, ignore_errors=True)

    # ---- lifecycle -----------------------------------------------------
    def close(self):
        for point in self._points.values():
            point._closed = True
            point._close_readers()
        self._points.clear()


# ---------------------------------------------------------------------------
# rollback value objects
# ---------------------------------------------------------------------------
class RollbackChange:
    """One key-level difference between the current view and a restore point.

    ``kind`` is ``"add"`` (key only in the restore point), ``"replace"`` (both
    sides have the key but values differ) or ``"delete"`` (key only in the
    current data).  Missing sides use ``None`` and ``*_present == False``.
    Iterating yields ``(key, kind, before, after)``.
    """

    __slots__ = (
        "key", "kind", "before", "after", "before_present", "after_present",
    )

    def __init__(self, key, kind, before, after, before_present, after_present):
        self.key = bytes(key)
        self.kind = kind
        self.before = before
        self.after = after
        self.before_present = bool(before_present)
        self.after_present = bool(after_present)

    # ---- aliases -------------------------------------------------------
    @property
    def action(self):
        return self.kind

    @property
    def change(self):
        return self.kind

    @property
    def change_type(self):
        return {"add": "insert", "replace": "update", "delete": "delete"}[
            self.kind
        ]

    @property
    def operation(self):
        return self.kind

    @property
    def type(self):
        return self.kind

    @property
    def op(self):
        return "delete" if self.kind == "delete" else "put"

    @property
    def before_value(self):
        return self.before

    @property
    def after_value(self):
        return self.after

    @property
    def old_value(self):
        return self.before

    @property
    def new_value(self):
        return self.after

    @property
    def old(self):
        return self.before

    @property
    def new(self):
        return self.after

    @property
    def is_add(self):
        return self.kind == "add"

    @property
    def is_replace(self):
        return self.kind == "replace"

    @property
    def is_update(self):
        return self.kind == "replace"

    @property
    def is_delete(self):
        return self.kind == "delete"

    @property
    def before_missing(self):
        return not self.before_present

    @property
    def after_missing(self):
        return not self.after_present

    def as_dict(self):
        return {
            "key": self.key,
            "kind": self.kind,
            "change_type": self.change_type,
            "before": self.before,
            "after": self.after,
            "before_present": self.before_present,
            "after_present": self.after_present,
        }

    def __len__(self):
        return 4

    def __iter__(self):
        return iter((self.key, self.kind, self.before, self.after))

    def __getitem__(self, item):
        if isinstance(item, str):
            data = self.as_dict()
            aliases = {
                "action": self.action,
                "change": self.change,
                "old": self.before,
                "new": self.after,
                "old_value": self.before,
                "new_value": self.after,
                "before_value": self.before,
                "after_value": self.after,
                "op": self.op,
                "type": self.type,
                "operation": self.operation,
            }
            if item in aliases:
                return aliases[item]
            if item in data:
                return data[item]
            raise KeyError(item)
        return tuple(self)[item]

    def get(self, item, default=None):
        try:
            return self[item]
        except (KeyError, IndexError, TypeError):
            return default

    def __eq__(self, other):
        if isinstance(other, RollbackChange):
            return tuple(self) == tuple(other)
        if isinstance(other, (tuple, list)):
            return tuple(self) == tuple(other)
        return NotImplemented

    def __ne__(self, other):
        result = self.__eq__(other)
        return NotImplemented if result is NotImplemented else not result

    def __hash__(self):
        return hash((self.key, self.kind, self.before, self.after))

    def __repr__(self):
        return "RollbackChange(key=%r, kind=%r, before=%r, after=%r)" % (
            self.key, self.kind, self.before, self.after
        )


def compute_changes(snapshot_pairs, current_pairs):
    """Merge two sorted ``(key, value)`` streams into a list of changes."""
    changes = []
    snap_iter = iter(snapshot_pairs)
    cur_iter = iter(current_pairs)
    snap = next(snap_iter, _END)
    cur = next(cur_iter, _END)
    while snap is not _END or cur is not _END:
        if cur is _END or (snap is not _END and snap[0] < cur[0]):
            changes.append(
                RollbackChange(snap[0], "add", None, snap[1], False, True)
            )
            snap = next(snap_iter, _END)
        elif snap is _END or cur[0] < snap[0]:
            changes.append(
                RollbackChange(cur[0], "delete", cur[1], None, True, False)
            )
            cur = next(cur_iter, _END)
        else:
            if snap[1] != cur[1]:
                changes.append(
                    RollbackChange(
                        snap[0], "replace", cur[1], snap[1], True, True
                    )
                )
            snap = next(snap_iter, _END)
            cur = next(cur_iter, _END)
    return changes


class RollbackPreview:
    """A fixed, inspectable plan for reverting one key interval.

    The preview is bound to the database open that produced it.  It records the
    exact current formal view it was computed from, so subsequent writes that
    touch the interval can be detected as a conflict rather than silently
    invalidating the plan.  Call :meth:`confirm` to apply it atomically, or
    :meth:`discard` to release it.
    """

    def __init__(self, db, token, point, lo, hi, sources, preview_id,
                 mutation_base):
        self._db = db
        self._token = token
        self._point = point
        self._name = point.name
        self._lo = lo
        self._hi = hi
        self._sources = sources
        self._preview_id = preview_id
        # Sequence watermark at which the current view was captured.  Formal
        # mutations with sequence < ``_mutation_base`` are already reflected in
        # the diff; anything at or above it is checked for conflicts.
        self._mutation_base = mutation_base
        self._changes = ()
        self._conflicted = False
        self._consumed = False
        self._closed = False
        self._released = False
        self._result = None
        self._lock = threading.Lock()

    # ---- metadata ------------------------------------------------------
    @property
    def name(self):
        return self._name

    @property
    def restore_point(self):
        return self._name

    @property
    def restore_point_name(self):
        return self._name

    @property
    def point(self):
        return self._point

    @property
    def lo(self):
        return self._lo

    @property
    def hi(self):
        return self._hi

    @property
    def lower_bound(self):
        return self._lo

    @property
    def upper_bound(self):
        return self._hi

    @property
    def changes(self):
        return list(self._changes)

    @property
    def records(self):
        return list(self._changes)

    @property
    def deltas(self):
        return list(self._changes)

    @property
    def diff(self):
        return list(self._changes)

    @property
    def entries(self):
        return list(self._changes)

    @property
    def change_count(self):
        return len(self._changes)

    @property
    def has_changes(self):
        return bool(self._changes)

    @property
    def is_empty(self):
        return not self._changes

    @property
    def conflicted(self):
        return self._conflicted

    @property
    def consumed(self):
        return self._consumed

    @property
    def closed(self):
        return self._closed

    @property
    def result(self):
        return self._result

    def _set_changes(self, changes):
        self._changes = tuple(changes)

    def _contains(self, key):
        return key_in_rollback_interval(key, self._lo, self._hi)

    def __len__(self):
        return len(self._changes)

    def __iter__(self):
        return iter(self._changes)

    def __getitem__(self, index):
        return self._changes[index]

    def __repr__(self):
        state = "conflicted" if self._conflicted else "ready"
        return (
            "RollbackPreview(restore_point=%r, lo=%r, hi=%r, changes=%d, %s)"
            % (self._name, self._lo, self._hi, len(self._changes), state)
        )

    # ---- confirmation --------------------------------------------------
    def confirm(self):
        """Apply this preview atomically.  Returns a RollbackResult."""
        result = self._db._confirm_rollback(self)
        self._result = result
        return result

    commit = confirm
    apply = confirm
    apply_rollback = confirm
    rollback = confirm
    execute = confirm

    # ---- lifecycle -----------------------------------------------------
    def _ensure_confirmable(self, db):
        if self._closed:
            raise _preview_error("rollback preview has been discarded")
        if self._consumed:
            raise _preview_error("rollback preview has already been confirmed")
        if self._db is not db or self._token is not db._db_token:
            raise _preview_error(
                "rollback preview belongs to a different database open"
            )
        if db._rollback_previews.get(self._preview_id) is not self:
            raise _preview_error("rollback preview is no longer registered")

    def _release_sources(self):
        with self._lock:
            if self._released:
                return
            self._released = True
            sources = self._sources
            self._sources = None
        if sources is not None:
            self._db._release_readers(sources[3])

    def _invalidate(self):
        self._closed = True
        self._release_sources()

    def discard(self):
        """Release the preview without changing any data."""
        self._db._discard_rollback_preview(self)
        self._closed = True

    cancel = discard
    abort = discard
    close = discard
    release = discard

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if not self._consumed and not self._closed:
            try:
                self.discard()
            except Exception:
                pass
        return False


def _preview_error(message):
    return RollbackPreviewError(message)


class RollbackResult:
    """The outcome of a confirmed rollback preview."""

    def __init__(self, preview, changes):
        self.preview = preview
        self.name = preview.name
        self.restore_point = preview.name
        self.restore_point_name = preview.name
        self.lo = preview.lo
        self.hi = preview.hi
        self.changes = list(changes)
        self.records = self.changes
        self.change_count = len(self.changes)
        self.applied = self.change_count

    def __len__(self):
        return len(self.changes)

    def __iter__(self):
        return iter(self.changes)

    def __getitem__(self, index):
        return self.changes[index]

    def as_dict(self):
        return {
            "restore_point": self.name,
            "lo": self.lo,
            "hi": self.hi,
            "changes": [change.as_dict() for change in self.changes],
            "applied": self.applied,
        }

    def __repr__(self):
        return (
            "RollbackResult(restore_point=%r, lo=%r, hi=%r, applied=%d)"
            % (self.name, self.lo, self.hi, self.applied)
        )
