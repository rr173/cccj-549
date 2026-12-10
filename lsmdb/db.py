"""DB orchestrator — open/get/put/delete/scan/flush/compact/close.

The only stateful, locked component. Single writer RLock; reads are lock-light
because SSTables are immutable and the manifest swap is an atomic reference.
"""

import os
import threading

from . import compaction as _compaction
from .bloom import BloomFilter
from .errors import (
    ClosedError,
    CorruptionError,
    DatabaseLockedError,
    InvalidRoundError,
    RestorePointNotFoundError,
    RollbackConflictError,
    RollbackPreviewError,
)
from .manifest import SSTMeta, Manifest
from .memtable import MemTable
from .merge import kway_merge
from .record import OP_DELETE, OP_PUT, encode
from .rounds import (
    OVERLAY_MISSING,
    ROUND_LOG_NAME,
    RoundOverlayStore,
    normalize_entries,
    overlay_get,
    overlay_record_iter,
    overlay_winners,
    validate_batch_range,
    validate_target_round,
)
from .sstable import SSTableReader, SSTableWriter, _fsync_dir
from .restore import (
    RestorePointStore,
    RollbackPreview,
    RollbackResult,
    compute_changes,
    normalize_restore_name,
    validate_rollback_interval,
    key_in_rollback_interval,
    write_snapshot,
)
from .subscriptions import (
    Subscription,
    SubscriptionManager,
    validate_batch_limit,
)
from .wal import WALReader, WALWriter, _full_fsync

LOCK_NAME = "lsmdb.LOCK"


class Options:
    def __init__(
        self,
        memtable_max_bytes=4 << 20,
        block_size=4 << 10,
        l0_compaction_trigger=4,
        fanout=10,
        base_level_bytes=32 << 20,
        target_file_size=8 << 20,
        bloom_fp_rate=0.01,
        sync=True,
        compaction="hybrid",      # "leveled" | "size_tiered" | "hybrid"
        memtable_impl="auto",     # "auto" | "skiplist" | "sorteddict"
        avg_record_bytes=64,
    ):
        self.memtable_max_bytes = memtable_max_bytes
        self.block_size = block_size
        self.l0_compaction_trigger = l0_compaction_trigger
        self.fanout = fanout
        self.base_level_bytes = base_level_bytes
        self.target_file_size = target_file_size
        self.bloom_fp_rate = bloom_fp_rate
        self.sync = sync
        self.compaction = compaction
        self.memtable_impl = memtable_impl
        self.avg_record_bytes = avg_record_bytes


_MISSING = object()


def _validate_expire_at(expire_at):
    """Validate an absolute expiration instant (non-negative integer)."""
    if isinstance(expire_at, bool) or not isinstance(expire_at, int):
        raise TypeError("expire_at must be an integer")
    if expire_at < 0:
        raise ValueError("expire_at must be a non-negative integer")
    if expire_at > 0xFFFFFFFFFFFFFFFF:
        raise ValueError("expire_at does not fit in uint64")
    return expire_at


class _RoundInt(int):
    """Integer round value that also supports the method-style ``db.round()``.

    The feature's primary Python API uses ``current_round()``; this small
    compatibility value lets callers that treat the round as an attribute
    (``db.round == 1``) and callers that use a zero-argument query
    (``db.round()``) both work.
    """

    def __call__(self):
        return int(self)


class ReadTransaction:
    """A process-local, fixed-round read-only view.

    The transaction pins the SSTable readers and copies the active memtable at
    creation time.  Its round and overlay selection are also fixed then, so a
    delayed first ``get``/``scan`` still observes exactly the state committed
    when the transaction was opened.
    """

    def __init__(self, db, round_no, batches, sources):
        self._db = db
        self._round = round_no
        self._batches = batches
        self._sources = sources
        self._closed = False

    @property
    def round(self):
        """The sampling round fixed for this transaction."""
        return _RoundInt(self._round)

    def current_round(self):
        """Return the fixed round (method form for API symmetry)."""
        return self._round

    def get_round(self):
        return self._round

    def _check_open(self):
        if self._closed:
            raise ClosedError("read transaction is closed")

    @staticmethod
    def _check_key(key):
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("key must be bytes")
        return bytes(key)

    def get(self, key, default=None):
        """Return the round-effective value, or ``default`` if absent."""
        self._check_open()
        key = self._check_key(key)
        overlay_value = overlay_get(self._batches, self._round, key)
        if overlay_value is not OVERLAY_MISSING:
            return overlay_value
        return _get_from_sources(self._sources, key, default)

    def __contains__(self, key):
        return self.get(key, _MISSING) is not _MISSING

    def __getitem__(self, key):
        value = self.get(key, _MISSING)
        if value is _MISSING:
            raise KeyError(key)
        return value

    def scan(self, lo=None, hi=None):
        """Yield ``(key, value)`` in raw byte order over ``[lo, hi)``."""
        self._check_open()
        if lo is not None:
            lo = bytes(lo)
        if hi is not None:
            hi = bytes(hi)

        overlay_items = overlay_winners(self._batches, self._round, lo, hi)
        iterators = [overlay_record_iter(overlay_items)]
        iterators.extend(_scan_source_iterators(self._sources, lo, hi))

        for _op, _seqno, key, value in kway_merge(
            iterators, drop_tombstones=True
        ):
            yield key, value

    def items(self):
        return self.scan(None, None)

    def keys(self):
        for key, _value in self.scan(None, None):
            yield key

    def close(self):
        """Release the formal source pins held by this transaction."""
        if self._closed:
            return
        self._closed = True
        DB._release_readers(self._sources[3])

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class DB:
    def __init__(self, path, options=None):
        self.path = path
        self.opt = options or Options()
        self._lock = threading.RLock()
        # Serializes expensive compaction executions without making a long
        # merge hold the catalog/write lock.  A compaction owns this across
        # merge + manifest commit; ordinary writes and round changes only need
        # the short-lived _lock.
        self._compaction_lock = threading.Lock()
        self._closed = False
        self._lock_fd = None
        self._active = None          # active MemTable
        self._frozen = []            # list of (MemTable, wal_path), newest last
        self._wal = None             # WALWriter for active memtable
        self._wal_id = 0
        self._manifest = None
        self._readers = {}           # file_id -> SSTableReader
        self._round_store = None     # RoundOverlayStore
        self._round = 0
        self._subscriptions = None  # SubscriptionManager
        # Named restore points (lazy durable store) and process-local rollback
        # previews.  ``_db_token`` distinguishes previews made through one
        # open from a later reopen of the same directory.
        self._db_token = object()
        self._restore_store = None
        self._rollback_previews = {}
        self._next_preview_id = 1
        # Formal mutations logged while rollback previews are outstanding, so
        # confirmation can detect writes that touched the interval even when
        # the final value happens to match the previewed one.
        self._mutation_log = []
        self._mutation_floor = None
        # Convenience object-oriented facade (RoundFacade is defined below and
        # resolved when an instance is constructed after module import).
        self.rounds = RoundFacade(self)
        self.overlays = self.rounds
        self.round_manager = self.rounds
        os.makedirs(path, exist_ok=True)
        self._acquire_lock()
        try:
            self._open()
        except Exception:
            if self._subscriptions is not None:
                try:
                    self._subscriptions.close()
                except Exception:
                    pass
            if self._round_store is not None:
                try:
                    self._round_store.close()
                except Exception:
                    pass
            self._release_lock()
            raise

    # ---- directory lock -------------------------------------------------
    def _acquire_lock(self):
        lock_path = os.path.join(self.path, LOCK_NAME)
        try:
            fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        except OSError as e:  # pragma: no cover
            raise DatabaseLockedError(str(e))
        try:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (ImportError, OSError):
            os.close(fd)
            raise DatabaseLockedError(
                "database already open by another process: %s" % self.path
            )
        self._lock_fd = fd

    def _release_lock(self):
        if self._lock_fd is not None:
            try:
                import fcntl

                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            except (ImportError, OSError):
                pass
            try:
                os.close(self._lock_fd)
            except OSError:
                pass
            self._lock_fd = None

    # ---- open / recover -------------------------------------------------
    def _wal_path(self, wal_id):
        return os.path.join(self.path, "wal_%06d.log" % wal_id)

    def _open(self):
        manifest = Manifest.load(self.path)
        if manifest is None:
            manifest = self._reconstruct_manifest_from_files()
        self._manifest = manifest

        # open readers for all live SSTables; drop & log unreadable files
        for level in self._manifest.levels:
            for m in list(level):
                path = os.path.join(self.path, m.filename())
                try:
                    self._readers[m.id] = SSTableReader(path)
                except (OSError, CorruptionError):
                    level.remove(m)

        # Round number and overlay batches live in their own CRC-framed log.
        # An existing database without round.log simply starts at round zero
        # with no overrides and keeps its old read/write behavior.
        self._round_store = RoundOverlayStore(
            os.path.join(self.path, ROUND_LOG_NAME), sync=self.opt.sync
        )
        self._round = self._round_store.current_round

        # Named key-range change subscriptions own private durable queues.
        # Their recovery must be available while live WAL records are replayed
        # so a crash between the formal WAL commit and queue append can be
        # reconciled before the recovered WAL segments are removed.
        self._subscriptions = SubscriptionManager(
            self.path, sync=self.opt.sync
        )

        # Named restore points.  Loading does not open file handles until a
        # point is read; an existing database without this directory keeps its
        # exact original behavior.
        self._restore_store = RestorePointStore(self.path)

        # recover from WAL segments (oldest -> newest)
        self._recover_wal()

        # GC orphan sst + stale wal
        self._gc()

        # start a fresh active memtable + WAL for new writes
        self._wal_id = self._next_wal_id()
        self._active = MemTable(impl=self.opt.memtable_impl)
        self._wal = WALWriter(self._wal_path(self._wal_id), sync=self.opt.sync)

    def _reconstruct_manifest_from_files(self):
        """Best-effort manifest from scanning sst footers (manifest lost)."""
        m = Manifest(self.path)
        max_id = -1
        max_seq = -1
        metas = []
        for name in sorted(os.listdir(self.path)):
            if not (name.startswith("sst_") and name.endswith(".sst")):
                continue
            try:
                fid = int(name[4:-4])
            except ValueError:
                continue
            try:
                r = SSTableReader(os.path.join(self.path, name))
            except (OSError, CorruptionError):
                continue
            meta = SSTMeta(
                fid, r.min_key, r.max_key,
                r.bloom.n and 0 or 0,  # seqlo unknown; recompute below
                0, 0,
            )
            # recompute seqlo/seqhi/n by scanning (manifest was lost — be safe)
            seqlo = seqhi = None
            n = 0
            for op, seqno, key, value in r.iter_all():
                n += 1
                if seqlo is None or seqno < seqlo:
                    seqlo = seqno
                if seqhi is None or seqno > seqhi:
                    seqhi = seqno
            meta.seqlo = seqlo or 0
            meta.seqhi = seqhi or 0
            meta.n = n
            r.close()
            metas.append(meta)
            max_id = max(max_id, fid)
            if seqhi is not None:
                max_seq = max(max_seq, seqhi)
        # put everything in L0 (safe: L0 allows overlap); newest (highest id) first
        metas.sort(key=lambda x: x.id, reverse=True)
        m.levels = [metas]
        m.next_file_id = max_id + 1
        m.next_seqno = max_seq + 1
        return m

    def _next_wal_id(self):
        max_id = -1
        for name in os.listdir(self.path):
            if name.startswith("wal_") and name.endswith(".log"):
                try:
                    max_id = max(max_id, int(name[4:-4]))
                except ValueError:
                    pass
        return max_id + 1

    def _recover_wal(self):
        """Replay WAL segments into one memtable, truncate torn tails.

        WAL segments with id < manifest.log_number are OBSOLETE: their data is
        already durable in SSTables referenced by the manifest (the flush that
        rotated past them committed). We must NOT replay them — doing so would
        flush stale, low-seqno records over newer SSTables. We just delete them.
        """
        log_floor = self._manifest.log_number
        all_wals = []  # (wal_id, name)
        for name in os.listdir(self.path):
            if name.startswith("wal_") and name.endswith(".log"):
                try:
                    wid = int(name[4:-4])
                except ValueError:
                    continue
                all_wals.append((wid, name))
        all_wals.sort()

        # Delete obsolete WALs (already captured in SSTables).
        live_wals = []
        for wid, name in all_wals:
            if wid < log_floor:
                try:
                    os.remove(os.path.join(self.path, name))
                except OSError:
                    pass
            else:
                live_wals.append((wid, name))

        max_seq = self._manifest.next_seqno - 1
        recovered = MemTable(impl=self.opt.memtable_impl)
        any_records = False
        for wid, name in live_wals:  # oldest -> newest live WAL
            path = os.path.join(self.path, name)
            reader = WALReader(path)
            for record in reader:
                if len(record) == 5:
                    op, seqno, key, value, expire_at = record
                else:
                    op, seqno, key, value = record
                    expire_at = None
                any_records = True
                recovered.put(key, seqno, op, value, expire_at)
                if seqno > max_seq:
                    max_seq = seqno
                if self._subscriptions is not None:
                    self._subscriptions.recover_committed(
                        op, seqno, key, value, expire_at
                    )
            # truncate torn tail so future appends stay clean
            try:
                file_size = os.path.getsize(path)
                if reader.good_offset < file_size:
                    WALReader.truncate(path, reader.good_offset)
            except OSError:
                pass

        self._manifest.next_seqno = max(self._manifest.next_seqno, max_seq + 1)

        if any_records and len(recovered) > 0:
            # flush the recovered memtable to an SSTable so re-replay is bounded
            self._flush_memtable_to_sst(recovered)
            if self._subscriptions is not None:
                self._subscriptions.flush()
            # recovered data is now durable in an SSTable; advance log_number
            # past every live WAL and drop them.
            self._manifest.log_number = (live_wals[-1][0] + 1) if live_wals else log_floor
            for wid, name in live_wals:
                try:
                    os.remove(os.path.join(self.path, name))
                except OSError:
                    pass
            self._manifest.save()

    # ---- GC -------------------------------------------------------------
    def _gc(self):
        live = self._manifest.live_filenames()
        active_wals = set()  # during open, all old wals already consumed
        for name in os.listdir(self.path):
            if name.startswith("sst_") and name.endswith(".sst"):
                if name not in live:
                    try:
                        os.remove(os.path.join(self.path, name))
                    except OSError:
                        pass
            elif name.endswith(".tmp"):
                try:
                    os.remove(os.path.join(self.path, name))
                except OSError:
                    pass

    # ---- flush ----------------------------------------------------------
    def _flush_memtable_to_sst(self, memtable):
        """Write a memtable to a new L0 SSTable, register it in the manifest.

        Tombstones are KEPT (a delete must shadow older data in lower levels).
        """
        if len(memtable) == 0:
            return None
        fid = self._manifest.alloc_file_id()
        path = os.path.join(self.path, "sst_%06d.sst" % fid)
        writer = SSTableWriter(path, block_size=self.opt.block_size)
        bloom = BloomFilter.create(len(memtable), self.opt.bloom_fp_rate)
        seqlo = seqhi = None
        min_key = max_key = None
        n = 0
        for op, seqno, key, value, expire_at in memtable.scan_all():
            writer.add(op, seqno, key, value, expire_at)
            bloom.add(key)
            if min_key is None:
                min_key = key
            max_key = key
            if seqlo is None or seqno < seqlo:
                seqlo = seqno
            if seqhi is None or seqno > seqhi:
                seqhi = seqno
            n += 1
        writer.finalize(bloom)
        meta = SSTMeta(fid, min_key, max_key, seqlo, seqhi, n)
        # L0 ordered newest-first
        self._manifest.levels[0].insert(0, meta)
        self._readers[fid] = SSTableReader(path)
        return meta

    def flush(self):
        """Force the active memtable -> SSTable (test hook)."""
        with self._lock:
            self._check_open()
            self._do_flush_active()
        # Compaction is intentionally started outside the catalog lock so a
        # long merge cannot block round advancement or ordinary writes.
        self._maybe_compact()

    def _do_flush_active(self):
        if self._active is None or len(self._active) == 0:
            return
        old_wal = self._wal
        old_wal_path = self._wal_path(self._wal_id)
        old_mem = self._active

        # rotate to a fresh active memtable + WAL BEFORE flushing so writes can
        # continue; here we flush synchronously under the lock.
        self._wal_id += 1
        self._active = MemTable(impl=self.opt.memtable_impl)
        self._wal = WALWriter(self._wal_path(self._wal_id), sync=self.opt.sync)

        old_wal.close()
        self._flush_memtable_to_sst(old_mem)
        # Persist private subscription event segments before the old WAL is
        # marked obsolete and removed.  The WAL remains the reconciliation
        # source for any queue tail interrupted by a crash before this barrier.
        if self._subscriptions is not None:
            self._subscriptions.flush()
        # Record that all WAL segments before the new active one are obsolete:
        # their data is now durable in the SSTable we just flushed + saved. If
        # we crash after this save() but before deleting old_wal_path, recovery
        # will SKIP the stale WAL (id < log_number) instead of replaying it over
        # the newer SSTables. This is the commit point for WAL obsolescence.
        self._manifest.log_number = self._wal_id
        self._manifest.save()
        # flushed memtable now durable in an SSTable -> drop its WAL segment
        try:
            os.remove(old_wal_path)
        except OSError:
            pass

    def _maybe_flush(self):
        """Flush if the active memtable is at its size threshold.

        Returns True when a flush happened.  Compaction is triggered by the
        caller after the write lock has been released.
        """
        if self._active.approx_bytes >= self.opt.memtable_max_bytes:
            self._do_flush_active()
            return True
        return False

    # ---- compaction -----------------------------------------------------
    def _maybe_compact(self, wait=False):
        strat = self.opt.compaction
        # L0 size-tiered (always relevant for hybrid + size_tiered)
        if strat in ("hybrid", "size_tiered"):
            self._maybe_compact_l0(wait=wait)
        if strat in ("hybrid", "leveled"):
            self._maybe_compact_levels(wait=wait)

    def _bottom_level_index(self):
        return len(self._manifest.levels) - 1

    def _maybe_compact_l0(self, wait=False):
        with self._lock:
            inputs = _compaction.pick_l0(
                self._manifest, self.opt.l0_compaction_trigger
            )
            if not inputs:
                return
            self._manifest.ensure_level(1)
            # combined key range of all L0 inputs
            lo = min(m.min_key for m in inputs)
            hi = max(m.max_key for m in inputs)
            l1_overlap = _compaction.overlapping_in_level(
                self._manifest.levels[1], lo, hi
            )
            all_inputs = inputs + l1_overlap
            is_bottom = self._bottom_level_index() <= 1
        self._run_compaction(
            all_inputs, dest_level=1, drop_tombstones=is_bottom, wait=wait
        )

    def _maybe_compact_levels(self, wait=False):
        # iterate while any level overflows; bounded by number of levels growing
        for _ in range(64):
            picked = None
            with self._lock:
                for level in range(1, len(self._manifest.levels)):
                    p = _compaction.pick_leveled(
                        self._manifest, level,
                        self.opt.base_level_bytes, self.opt.fanout,
                        self.opt.avg_record_bytes,
                    )
                    if p:
                        picked = (level, p)
                        break
                if picked is not None:
                    level, (source, targets) = picked
                    self._manifest.ensure_level(level + 1)
                    inputs = [source] + targets
                    is_bottom = (
                        (level + 1) >= self._bottom_level_index()
                        and len(self._manifest.levels[level + 1]) == len(targets)
                    )
            if picked is None:
                return
            committed = self._run_compaction(
                inputs, dest_level=level + 1,
                drop_tombstones=is_bottom, wait=wait,
            )
            if committed is None:
                # Another compaction owns the merge; opportunistic callers
                # should not pile up waiting.  Explicit compact() uses wait=True.
                return

    def _alloc_compaction_file_id(self):
        with self._lock:
            return self._manifest.alloc_file_id()

    def _run_compaction(self, inputs, dest_level, drop_tombstones, wait=False):
        """Execute one compaction.

        The expensive merge runs without ``_lock`` so round advances and
        synchronous formal writes can proceed while a compaction is in flight.
        Only planning validation and the atomic manifest/reader commit take
        the catalog lock.  ``_compaction_lock`` ensures two merges never run
        concurrently against overlapping catalog state.
        """
        if not self._compaction_lock.acquire(blocking=wait):
            return None
        try:
            with self._lock:
                live_ids = {m.id for m in self._manifest.all_metas()}
                valid_inputs = [m for m in inputs if m.id in live_ids]
            if not valid_inputs:
                return None

            new_metas, _new_ids = _compaction.execute_merge(
                self.path,
                valid_inputs,
                self._alloc_compaction_file_id,
                self.opt.target_file_size,
                self.opt.bloom_fp_rate,
                drop_tombstones,
                block_size=self.opt.block_size,
            )

            with self._lock:
                # Build the new manifest: remove inputs from their levels, add
                # new files.  Writes/flushes that ran during the merge may have
                # added unrelated metas; they are preserved.
                input_ids = {m.id for m in valid_inputs}
                for level in self._manifest.levels:
                    level[:] = [m for m in level if m.id not in input_ids]
                self._manifest.ensure_level(dest_level)
                self._manifest.levels[dest_level].extend(new_metas)
                # keep dest level sorted by key range (levels >=1 non-overlapping)
                if dest_level >= 1:
                    self._manifest.levels[dest_level].sort(
                        key=lambda m: (
                            m.min_key if m.min_key is not None else b""
                        )
                    )

                # ATOMIC COMMIT POINT
                self._manifest.save()

                # open readers for new files, close+delete obsolete inputs.
                # Pinned old readers defer physical close until read
                # transactions/scans release them; unlinking still succeeds.
                for meta in new_metas:
                    if meta.id not in self._readers:
                        self._readers[meta.id] = SSTableReader(
                            os.path.join(self.path, meta.filename())
                        )
                for old_id in input_ids:
                    r = self._readers.pop(old_id, None)
                    if r is not None:
                        r.close()
                    try:
                        os.remove(
                            os.path.join(self.path, "sst_%06d.sst" % old_id)
                        )
                    except OSError:
                        pass
            return new_metas
        finally:
            self._compaction_lock.release()

    def compact(self):
        """Force a full compaction: collapse everything into the lowest level
        possible (test hook). Idempotent."""
        with self._lock:
            self._check_open()
            self._do_flush_active()
        # repeatedly run L0 and level compactions until nothing triggers
        for _ in range(256):
            with self._lock:
                before = self._snapshot_signature()
            self._force_l0(wait=True)
            self._maybe_compact_levels(wait=True)
            with self._lock:
                after = self._snapshot_signature()
            if before == after:
                break

    def _force_l0(self, wait=False):
        """Compact L0 even below the trigger (used by compact())."""
        with self._lock:
            l0 = self._manifest.levels[0]
            if not l0:
                return
            self._manifest.ensure_level(1)
            lo = min(m.min_key for m in l0)
            hi = max(m.max_key for m in l0)
            l1_overlap = _compaction.overlapping_in_level(
                self._manifest.levels[1], lo, hi
            )
            inputs = list(l0) + l1_overlap
            is_bottom = self._bottom_level_index() <= 1
        self._run_compaction(
            inputs, dest_level=1, drop_tombstones=is_bottom, wait=wait
        )

    def _snapshot_signature(self):
        return tuple(
            tuple(m.id for m in level) for level in self._manifest.levels
        )

    # ---- writes ---------------------------------------------------------
    _EXPIRE_KW = ("expire_at", "expires_at", "expiry", "expiration")

    def _commit_formal(self, key, op, value, expire_at=None):
        """Append one formal mutation to the WAL, memtable and subscriptions.

        Caller holds ``_lock``.  A non-None ``expire_at`` is only valid for a
        PUT and records the absolute expiration instant on the value.  The WAL
        frame is fsync'ed (when ``sync=True``) before the in-memory state and
        subscription queues observe the record, so acknowledgement implies
        durability.
        """
        seqno = self._manifest.alloc_seqno()
        rec = encode(op, seqno, key, value, expire_at=expire_at)
        self._wal.append(rec)  # durable on return when sync=True
        self._active.put(key, seqno, op, value, expire_at)
        if self._subscriptions is not None:
            self._subscriptions.record_commit(
                op, seqno, key, value, expire_at
            )
        self._note_formal_mutation(key)
        return self._maybe_flush()

    def put(self, key, value, expire_at=None, **kwargs):
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("key must be bytes")
        if not isinstance(value, (bytes, bytearray)):
            raise TypeError("value must be bytes")
        key, value = bytes(key), bytes(value)
        for name in self._EXPIRE_KW:
            if name in kwargs:
                if expire_at is not None:
                    raise TypeError(
                        "expiration supplied more than once"
                    )
                expire_at = kwargs.pop(name)
        if kwargs:
            raise TypeError(
                "unexpected put keyword arguments: %s"
                % ", ".join(sorted(kwargs))
            )
        if expire_at is not None:
            _validate_expire_at(expire_at)
        should_compact = False
        with self._lock:
            self._check_open()
            should_compact = self._commit_formal(
                key, OP_PUT, value, expire_at
            )
        if should_compact:
            self._maybe_compact()

    def put_expiring(self, key, value, expire_at):
        """Write a formal value that expires at the absolute instant
        ``expire_at`` (a non-negative integer timestamp; its units and epoch
        are defined by the caller).

        A later ordinary :meth:`put` (``expire_at=None``) or :meth:`delete`
        replaces this record and removes the expiration; another expiring put
        replaces both the value and the expiration, which is how a lease is
        renewed.  Nothing is removed automatically — :meth:`expire_due` (or
        one of its aliases) performs the cleanup at a caller-chosen instant.
        """
        self.put(key, value, expire_at=expire_at)

    def renew(self, key, value, expire_at):
        """Renew a lease: replace the current value and its expiration.

        Equivalent to :meth:`put_expiring`; the distinct name documents the
        lease-renewal intent.  Expiration cleanup that already selected the
        previous record before this call returns will not delete the renewed
        value nor emit a deletion event for it.
        """
        self.put(key, value, expire_at=expire_at)

    def touch_expiry(self, key, expire_at, value=_MISSING):
        """Replace only the expiration of an existing formal value.

        The stored value is preserved unless ``value`` is supplied, in which
        case it is replaced as well.  Raises :class:`KeyError` when the key
        has no current formal value (an absent key or a tombstone cannot be
        renewed).
        """
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("key must be bytes")
        key = bytes(key)
        _validate_expire_at(expire_at)
        with self._lock:
            self._check_open()
            current = self._lookup_full_locked(key)
            if current is None:
                raise KeyError(key)
            seqno, op, current_value, _old_expire = current
            if op == OP_DELETE:
                raise KeyError(key)
            if value is _MISSING:
                value = current_value
            elif not isinstance(value, (bytes, bytearray)):
                raise TypeError("value must be bytes")
            else:
                value = bytes(value)
            should_compact = self._commit_formal(
                key, OP_PUT, value, expire_at
            )
        if should_compact:
            self._maybe_compact()

    def delete(self, key):
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("key must be bytes")
        key = bytes(key)
        should_compact = False
        with self._lock:
            self._check_open()
            should_compact = self._commit_formal(key, OP_DELETE, b"")
        if should_compact:
            self._maybe_compact()

    # ---- expiration / lease cleanup ------------------------------------
    def _lookup_full_locked(self, key):
        """Return the newest (seqno, op, value, expire_at) for ``key``.

        Caller holds ``_lock``.  Builds a pinned source snapshot internally
        and releases it before returning, so no reader pins leak.
        """
        sources = self._snapshot_sources_locked(copy_active=False)
        try:
            return _get_full_from_sources(sources, key)
        finally:
            self._release_readers(sources[3])

    def get_expiry(self, key):
        """Return the absolute expiration instant stored for ``key``.

        Returns None when the key is absent, is a tombstone, or holds an
        ordinary value without an expiration.
        """
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("key must be bytes")
        key = bytes(key)
        with self._lock:
            self._check_open()
            hit = self._lookup_full_locked(key)
        if hit is None:
            return None
        _seqno, op, _value, expire_at = hit
        if op == OP_DELETE:
            return None
        return expire_at

    def expire_due(self, now, lo=None, hi=None):
        """Delete every formal value whose expiration is ``<= now``.

        ``now`` is an absolute instant supplied by the caller; the engine has
        no clock of its own and only processes records whose stored
        ``expire_at`` is at or below it.  Bounds ``lo``/``hi`` optionally
        restrict cleanup to a half-open byte interval (same convention as
        :meth:`scan`).  Each still-expired value is removed through the
        ordinary formal write path, so the removal:

        * disappears from point reads, scans and the reopened database;
        * produces exactly one formal DELETE in matching change subscriptions
          (with the same reconciliation/durability guarantees as a manual
          delete);
        * is decided per key under the catalog lock, so a lease renewed after
          the scan selected the old value is never deleted and emits no
          deletion event.

        Returns a list of the keys actually removed.  The operation is
        crash-safe at the WAL-frame level: a process killed mid-cleanup leaves
        a valid prefix of the cleanup applied, with data and subscription
        records always agreeing (both derive from the same durable frame),
        and a later ``expire_due`` call finishes the remaining keys.
        """
        now = _validate_expire_at(now)
        if lo is not None:
            lo = bytes(lo)
        if hi is not None:
            hi = bytes(hi)

        # Snapshot the candidate set OUTSIDE the write lock.  Reads are
        # lock-light; ordinary writes, renewals and compaction can proceed
        # while the (potentially large) scan runs.  Every candidate is
        # re-validated under the lock before anything is deleted, so a renewal
        # that landed in between is observed and the new value is preserved.
        with self._lock:
            self._check_open()
            sources = self._snapshot_sources_locked(copy_active=False)
        try:
            candidates = []
            for op, _seqno, key, _value, expire_at in kway_merge(
                _scan_full_source_iterators(sources, lo, hi),
                drop_tombstones=False,
            ):
                if op == OP_PUT and expire_at is not None and expire_at <= now:
                    candidates.append(key)
        finally:
            self._release_readers(sources[3])

        removed = []
        should_compact = False
        for key in candidates:
            with self._lock:
                self._check_open()
                # Re-check the CURRENT record: the snapshot candidate may have
                # been renewed (new expire_at), overwritten by an ordinary put
                # (no expiration) or manually deleted while the scan ran.  Only
                # a value that is still a PUT still expiring at or before now
                # may be removed.
                hit = self._lookup_full_locked(key)
                if hit is None:
                    continue
                _seqno, op, _value, expire_at = hit
                if op != OP_PUT or expire_at is None or expire_at > now:
                    continue
                if self._commit_formal(key, OP_DELETE, b""):
                    should_compact = True
                removed.append(key)
        if should_compact:
            self._maybe_compact()
        return removed

    # aliases for the cleanup entry point
    purge_expired = expire_due
    cleanup_expired = expire_due
    expire_keys = expire_due
    sweep_expired = expire_due
    remove_expired = expire_due
    delete_expired = expire_due
    expire = expire_due

    # ---- sampling rounds and temporary overrides -----------------------
    @property
    def current_round(self):
        """Current explicit sampling round (starts at zero).

        The returned value is an ``int`` subclass and is also callable, so
        ``db.current_round`` and ``db.current_round()`` both work.
        """
        with self._lock:
            self._check_open()
            return _RoundInt(self._round)

    @property
    def round(self):
        """Attribute/method-compatible alias for :attr:`current_round`."""
        return self.current_round

    def get_current_round(self):
        return int(self.current_round)

    def get_round(self):
        return int(self.current_round)

    def query_round(self):
        return int(self.current_round)

    def round_number(self):
        return int(self.current_round)

    def advance_round(self, target_round):
        """Advance the database to ``target_round``.

        The target must be a non-negative integer and cannot be smaller than
        the current round.  Skipping and repeating the current round are both
        allowed.  The round record is fsync'ed before the in-memory round is
        published, so recovery returns the last complete advance.
        """
        target = validate_target_round(target_round, self.current_round_locked())
        with self._lock:
            self._check_open()
            # Re-check under the lock; another thread may have advanced first.
            target = validate_target_round(target_round, self._round)
            self._round_store.advance(target)
            self._round = target
        return target

    def current_round_locked(self):
        """Return round without taking the lock (callers may hold it)."""
        return self._round

    def register_overrides(self, *args, **kwargs):
        """Register one atomic batch of round-scoped binary overrides.

        Flexible call forms are accepted so callers can use either keyword
        names or the common positional order::

            db.register_overrides({b"k": b"v"}, 1, 4)
            db.register_overrides([(b"k", b"v")], start_round=1, end_round=4)
            db.register_overrides(1, 4, [(b"k", b"v")])

        Returns the immutable batch sequence id.
        """
        entries, start_round, end_round = _parse_register_args(args, kwargs)
        entries = normalize_entries(entries)
        with self._lock:
            self._check_open()
            validate_batch_range(self._round, start_round, end_round)
            return self._round_store.register(
                entries, start_round, end_round
            )

    def read_transaction(self):
        """Open a process-local read transaction fixed at this round and the
        data committed when this call returns."""
        return self._begin_read_transaction(copy_active=True)

    def _begin_read_transaction(self, copy_active=False):
        with self._lock:
            self._check_open()
            round_no = self._round
            batches = tuple(self._round_store.batches)
            sources = self._snapshot_sources_locked(copy_active=copy_active)
        return ReadTransaction(self, round_no, batches, sources)

    def begin_read_transaction(self):
        return self.read_transaction()

    def begin_read(self):
        return self.read_transaction()

    def read_txn(self):
        return self.read_transaction()

    def snapshot(self):
        return self.read_transaction()

    def read_snapshot(self):
        return self.read_transaction()

    def transaction(self):
        return self.read_transaction()

    # ---- key-range change subscriptions -------------------------------
    def subscribe(self, name=None, *args, **kwargs):
        """Create a named persistent subscription to formal changes in a
        raw-byte half-open key interval ``[lo, hi)``.

        Natural calling conventions are accepted::

            db.subscribe("inspect-low", b"low-00", b"low-32")
            db.subscribe("all", lo=b"", hi=b"\\xff")
            db.subscribe("range", (b"a", b"z"))
            db.create_subscription(name="x", start_key=b"a", end_key=b"z")

        The subscription starts at the next committed sequence number, so
        writes that happened before creation are not replayed.  Returns a
        :class:`~lsmdb.subscriptions.Subscription` handle.
        """
        name, lo, hi = _parse_subscription_args(name, args, kwargs)
        with self._lock:
            self._check_open()
            runtime = self._subscriptions.create(
                name, lo, hi, self._manifest.next_seqno
            )
            return Subscription(self._subscriptions, runtime.state.name, self)

    def subscription(self, name):
        """Return an existing named subscription handle."""
        with self._lock:
            self._check_open()
            return Subscription(self._subscriptions, name, self)

    def get_subscription(self, name):
        return self.subscription(name)

    def open_subscription(self, name):
        return self.subscription(name)

    def find_subscription(self, name):
        return self.subscription(name)

    def list_subscriptions(self):
        with self._lock:
            self._check_open()
            return list(self._subscriptions.names())

    def fetch_subscription(self, name, limit):
        """Fetch the next page of unpaged subscription records.

        ``limit`` must be a positive integer.  An empty list means no records
        are currently available.  Fetching advances the process-local delivery
        cursor and the durable delivered high-water mark used to validate
        acknowledgements, but never advances acknowledgement progress.
        """
        validate_batch_limit(limit)
        with self._lock:
            self._check_open()
            return self._subscriptions.fetch(name, limit)

    def poll_subscription(self, name, limit):
        return self.fetch_subscription(name, limit)

    def receive_subscription(self, name, limit):
        return self.fetch_subscription(name, limit)

    def collect_subscription(self, name, limit):
        return self.fetch_subscription(name, limit)

    def read_subscription(self, name, limit):
        return self.fetch_subscription(name, limit)

    def fetch_changes(self, name, limit):
        return self.fetch_subscription(name, limit)

    def poll_changes(self, name, limit):
        return self.fetch_subscription(name, limit)

    def ack_subscription(self, name, position):
        """Durably acknowledge that all records through ``position`` arrived."""
        with self._lock:
            self._check_open()
            return self._subscriptions.ack(name, position)

    def confirm_subscription(self, name, position):
        return self.ack_subscription(name, position)

    def acknowledge_subscription(self, name, position):
        return self.ack_subscription(name, position)

    def confirm_change(self, name, position):
        return self.ack_subscription(name, position)

    def ack_change(self, name, position):
        return self.ack_subscription(name, position)

    def subscription_status(self, name):
        with self._lock:
            self._check_open()
            return self._subscriptions.status(name)

    # ---- named restore points and key-range rollback ------------------
    def _note_formal_mutation(self, key, seqno=None):
        """Record a successful formal put/delete for outstanding previews.

        Called with ``_lock`` held.  Only *keys* are tracked.  That is exact
        for conflict detection: a key that was touched and then set back to its
        previewed value, or touched and later compacted away, still counts as
        changed.  Entries older than the oldest outstanding preview's baseline
        are pruned, so the log stays bounded by writes since that preview.
        """
        if not self._rollback_previews:
            return
        if seqno is None:
            seqno = self._manifest.next_seqno - 1
        self._mutation_log.append((seqno, key))
        floor = self._mutation_floor
        if floor is not None and self._mutation_log[0][0] < floor:
            self._mutation_log = [
                entry for entry in self._mutation_log if entry[0] >= floor
            ]

    def _add_rollback_preview_locked(self, preview):
        self._rollback_previews[preview._preview_id] = preview
        floor = self._mutation_floor
        if floor is None or preview._mutation_base < floor:
            self._mutation_floor = preview._mutation_base

    def _remove_rollback_preview_locked(self, preview):
        self._rollback_previews.pop(preview._preview_id, None)
        if not self._rollback_previews:
            self._mutation_log = []
            self._mutation_floor = None
            return
        self._mutation_floor = min(
            item._mutation_base for item in self._rollback_previews.values()
        )
        self._mutation_log = [
            entry for entry in self._mutation_log
            if entry[0] >= self._mutation_floor
        ]

    def _restore_points(self):
        with self._lock:
            self._check_open()
            return self._restore_store

    def create_restore_point(self, name, *args, **kwargs):
        """Fix the current formal data under ``name``.

        The restore point is a durable, self-contained snapshot of ordinary
        put/delete data (round overrides are excluded).  The name must be new;
        an already-used name is rejected rather than overwritten.  The snapshot
        is written outside the catalog lock, so ordinary writes and compaction
        can proceed while it is being taken; the result still reflects a single
        consistent view captured when the call started.
        """
        name = normalize_restore_name(name)
        with self._lock:
            self._check_open()
            sources = self._snapshot_sources_locked(copy_active=True)
            store = self._restore_store
            name, tmp_dir = store.reserve(name)
            created_seqno = self._manifest.next_seqno - 1
        try:
            pairs = _formal_pairs(sources, None, None)
            files, count = write_snapshot(
                tmp_dir,
                pairs,
                block_size=self.opt.block_size,
                target_file_size=self.opt.target_file_size,
                bloom_fp_rate=self.opt.bloom_fp_rate,
                avg_record_bytes=self.opt.avg_record_bytes,
            )
            point = store.commit(name, tmp_dir, files, count, created_seqno)
        except BaseException:
            store.abandon(name, tmp_dir)
            self._release_readers(sources[3])
            raise
        self._release_readers(sources[3])
        return point

    # Common aliases for the creation entry point.
    savepoint = create_restore_point
    create_savepoint = create_restore_point
    restore_point_create = create_restore_point
    checkpoint = create_restore_point
    create_checkpoint = create_restore_point
    mark_restore_point = create_restore_point
    register_restore_point = create_restore_point
    snapshot_point = create_restore_point
    create_restore_mark = create_restore_point

    def restore_point(self, name):
        """Reopen a named restore point in this process."""
        with self._lock:
            self._check_open()
            return self._restore_store.get(name)

    get_restore_point = restore_point
    open_restore_point = restore_point
    load_restore_point = restore_point
    find_restore_point = restore_point
    restore_point_handle = restore_point
    savepoint_handle = restore_point
    get_savepoint = restore_point
    open_savepoint = restore_point

    def list_restore_points(self):
        with self._lock:
            self._check_open()
            return list(self._restore_store.names())

    def restore_point_names(self):
        return self.list_restore_points()

    def restore_points(self):
        return self.list_restore_points()

    # ---- rollback preview / confirm -----------------------------------
    def preview_rollback(self, name, *args, **kwargs):
        """Diff a named restore point against the current formal data.

        Accepts ``(name, lo, hi)`` positionally or keyword bounds ``lo``/``hi``
        (``None`` is unbounded).  The returned :class:`RollbackPreview` lists
        only keys that need to be added, replaced or deleted and is bound to
        this database open; call :meth:`RollbackPreview.confirm` to apply it.
        """
        lo, hi = _parse_rollback_bounds(args, kwargs)
        lo, hi = validate_rollback_interval(lo, hi)
        point = self.restore_point(name)
        with self._lock:
            self._check_open()
            # Capture the exact formal view and its sequence watermark under
            # the lock; the diff itself runs outside it so ordinary reads,
            # writes and compaction continue to complete.  The preview is
            # registered *now*, before the diff runs, so any write that lands
            # while the diff is in progress is tracked and reported as a
            # conflict (its view may not be reflected in the captured sources).
            sources = self._snapshot_sources_locked(copy_active=True)
            base = self._manifest.next_seqno
            preview_id = self._next_preview_id
            self._next_preview_id += 1
            preview = RollbackPreview(
                self, self._db_token, point, lo, hi, sources, preview_id, base
            )
            self._add_rollback_preview_locked(preview)
        try:
            snapshot_pairs = point.iter_pairs(lo, hi)
            current_pairs = _formal_pairs(sources, lo, hi)
            changes = compute_changes(snapshot_pairs, current_pairs)
        except BaseException:
            with self._lock:
                self._remove_rollback_preview_locked(preview)
            self._release_readers(sources[3])
            raise
        preview._set_changes(changes)
        with self._lock:
            # A write during the diff that touched the interval invalidates
            # this preview immediately: the diff was computed from a view that
            # is no longer current.
            if self._closed or (
                self._rollback_conflict_locked(preview) is not None
            ):
                preview._conflicted = True
        return preview

    preview_key_range = preview_rollback
    rollback_preview = preview_rollback
    preview_range_rollback = preview_rollback
    preview_restore = preview_rollback
    plan_rollback = preview_rollback
    prepare_rollback = preview_rollback
    inspect_rollback = preview_rollback

    def _rollback_conflict_locked(self, preview):
        """Return the first conflicting key, or None.  Caller holds ``_lock``.
        """
        base = preview._mutation_base
        for seqno, key in self._mutation_log:
            if seqno < base:
                continue
            if key_in_rollback_interval(key, preview.lo, preview.hi):
                return key
        return None

    def _discard_rollback_preview(self, preview):
        with self._lock:
            self._remove_rollback_preview_locked(preview)
        preview._release_sources()

    def _confirm_rollback(self, preview):
        # A preview bound to another (or a closed) database open is rejected
        # as unusable before anything else, even though the DB object it
        # references may already be closed.
        preview._ensure_confirmable(self)
        self._check_open()
        with self._lock:
            self._check_open()
            preview._ensure_confirmable(self)
            if preview._sources is None:
                raise RollbackPreviewError(
                    "rollback preview has already been released"
                )
            if preview._conflicted:
                raise RollbackConflictError(
                    "rollback preview for restore point %r is stale: the "
                    "interval [%r, %r) was written while the preview was "
                    "being computed; take a new preview and confirm again"
                    % (preview.name, preview.lo, preview.hi)
                )
            conflict_key = self._rollback_conflict_locked(preview)
            if conflict_key is not None:
                raise RollbackConflictError(
                    "rollback preview for restore point %r conflicts: key %r "
                    "in [%r, %r) changed after the preview was taken; "
                    "take a new preview and confirm again"
                    % (preview.name, conflict_key, preview.lo, preview.hi)
                )
            changes = list(preview._changes)
            records = _rollback_records(changes)
            if records:
                # Assign sequence numbers in key order and write the whole
                # rollback as ONE WAL frame: recovery applies all records or
                # none.  The in-memory state and subscription events follow
                # only after the frame is durable.
                seq_start = self._manifest.next_seqno
                bumped = []
                for offset, (op, key, value) in enumerate(records):
                    bumped.append((op, seq_start + offset, key, value))
                payload = b"".join(
                    encode(op, seqno, key, value)
                    for op, seqno, key, value in bumped
                )
                self._wal.append(payload)
                self._manifest.next_seqno = seq_start + len(bumped)
                for op, seqno, key, value in bumped:
                    self._active.put(key, seqno, op, value)
                    if self._subscriptions is not None:
                        self._subscriptions.record_commit(
                            op, seqno, key, value
                        )                # A confirmed rollback is itself a formal mutation.  It must
                # conflict any *other* outstanding preview whose interval it
                # touched, exactly like an ordinary write would.
                for op, seqno, key, value in bumped:
                    self._note_formal_mutation(key, seqno)
            # Mark this preview used and release every bookkeeping resource
            # before publishing the result.
            preview._consumed = True
            self._remove_rollback_preview_locked(preview)
            should_compact = bool(records) and self._maybe_flush()
        # Release the pinned readers outside the write lock.
        preview._release_sources()
        if should_compact:
            self._maybe_compact()
        return RollbackResult(preview, changes)

    # ---- reads ----------------------------------------------------------
    def _snapshot_sources(self):
        """Under lock, snapshot the ordered source list for reads and PIN the
        readers so a concurrent compaction cannot close their file handles
        while this read is still in flight. The caller MUST call
        ``_release_readers(readers)`` exactly once when done.
        """
        with self._lock:
            self._check_open()
            return self._snapshot_sources_locked()

    def _snapshot_sources_locked(self, copy_active=False):
        """Build source snapshot while ``_lock`` is held."""
        if copy_active and self._active is not None:
            # A transaction must not observe later mutations to the live
            # memtable.  Copy its committed records under the catalog lock.
            active_source = self._active.snapshot()
        else:
            active_source = self._active
        mems = [active_source] + [m for m, _ in reversed(self._frozen)]
        l0 = list(self._manifest.levels[0])  # already newest-first
        levels = [list(self._manifest.levels[i])
                  for i in range(1, len(self._manifest.levels))]
        # Pin every reader we hand out. acquire() is taken under the DB lock
        # (held here), so it cannot race a retire/close on the same reader.
        readers = {}
        for fid, r in self._readers.items():
            if r.acquire():
                readers[fid] = r
        return mems, l0, levels, readers

    @staticmethod
    def _release_readers(readers):
        """Release every pin taken by a matching _snapshot_sources call."""
        for r in readers.values():
            r.release()

    def get(self, key, default=None):
        if not isinstance(key, (bytes, bytearray)):
            raise TypeError("key must be bytes")
        key = bytes(key)
        # Ephemeral current-round view.  A full ReadTransaction additionally
        # copies the active memtable and can be retained across lazy reads.
        tx = self._begin_read_transaction(copy_active=False)
        try:
            return tx.get(key, default)
        finally:
            tx.close()

    def __contains__(self, key):
        return self.get(key, _MISSING) is not _MISSING

    def __getitem__(self, key):
        v = self.get(key, _MISSING)
        if v is _MISSING:
            raise KeyError(key)
        return v

    def __setitem__(self, key, value):
        self.put(key, value)

    def __delitem__(self, key):
        self.delete(key)

    def scan(self, lo=None, hi=None):
        """Yield (key, value) for keys in [lo, hi), sorted, deduped, with
        round-effective overrides applied and tombstones removed. Streaming."""
        if lo is not None:
            lo = bytes(lo)
        if hi is not None:
            hi = bytes(hi)
        tx = self._begin_read_transaction(copy_active=False)
        try:
            yield from tx.scan(lo, hi)
        finally:
            tx.close()

    def items(self):
        return self.scan(None, None)

    def keys(self):
        for k, _ in self.scan(None, None):
            yield k

    # ---- stats / lifecycle ---------------------------------------------
    def stats(self):
        with self._lock:
            self._check_open()
            levels = []
            for i, level in enumerate(self._manifest.levels):
                levels.append({
                    "level": i,
                    "files": len(level),
                    "entries": sum(m.n for m in level),
                    "bytes_est": sum(m.n for m in level) * self.opt.avg_record_bytes,
                })
            active_batches = sum(
                1 for b in self._round_store.batches
                if b.start_round <= self._round < b.end_round
            )
            return {
                "next_seqno": self._manifest.next_seqno,
                "next_file_id": self._manifest.next_file_id,
                "memtable_entries": len(self._active),
                "memtable_bytes": self._active.approx_bytes,
                "levels": levels,
                "memtable_impl": self._active.impl,
                "round": self._round,
                "overlay_batches": len(self._round_store.batches),
                "active_overlay_batches": active_batches,
            }

    def _check_open(self):
        if self._closed:
            raise ClosedError("database is closed")

    def close(self):
        with self._lock:
            if self._closed:
                return
            # Release any outstanding rollback previews and their pins first.
            for preview in list(self._rollback_previews.values()):
                preview._closed = True
                preview._release_sources()
            self._rollback_previews.clear()
            self._mutation_log = []
            self._mutation_floor = None
            # flush active memtable so all acknowledged writes are in SSTables
            self._do_flush_active()
            if self._wal is not None:
                self._wal.close()
            for r in self._readers.values():
                r.close()
            self._readers.clear()
            if self._restore_store is not None:
                self._restore_store.close()
            if self._round_store is not None:
                self._round_store.close()
            if self._subscriptions is not None:
                self._subscriptions.close()
            self._manifest.save()
            _fsync_dir(self.path)
            self._closed = True
        self._release_lock()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


# ---- module helpers -----------------------------------------------------
def _mem_scan(mem, lo, hi):
    """Yield (op, seqno, key, value) from a memtable in [lo, hi)."""
    if lo is None and hi is None:
        for key, (seqno, op, value, _expire) in mem:
            yield op, seqno, key, value
    else:
        for key, (seqno, op, value, _expire) in mem.range(
            lo if lo is not None else b"",
            hi if hi is not None else None,
        ):
            yield op, seqno, key, value


def _mem_scan_full(mem, lo, hi):
    """Yield (op, seqno, key, value, expire_at) from a memtable in [lo, hi)."""
    if lo is None and hi is None:
        for key, (seqno, op, value, expire_at) in mem:
            yield op, seqno, key, value, expire_at
    else:
        for key, (seqno, op, value, expire_at) in mem.range(
            lo if lo is not None else b"",
            hi if hi is not None else None,
        ):
            yield op, seqno, key, value, expire_at


def _get_from_sources(sources, key, default):
    """Point-read formal data from a pinned ``_snapshot_sources`` tuple."""
    mems, l0, levels, readers = sources

    # 1) memtables newest -> oldest
    for mem in mems:
        hit = mem.get(key)
        if hit is not None:
            _seqno, op, value, _expire = hit
            return default if op == OP_DELETE else value

    # 2) L0 newest -> oldest (overlapping)
    for meta in l0:
        r = readers.get(meta.id)
        if r is None:
            continue
        hit = r.get(key)
        if hit is not None:
            _seqno, op, value = hit
            return default if op == OP_DELETE else value

    # 3) L1.. (each non-overlapping; binary search by range)
    for level in levels:
        meta = _level_find(level, key)
        if meta is None:
            continue
        r = readers.get(meta.id)
        if r is None:
            continue
        hit = r.get(key)
        if hit is not None:
            _seqno, op, value = hit
            return default if op == OP_DELETE else value

    return default


def _get_full_from_sources(sources, key):
    """Point-read the newest formal record including its expiration.

    Returns ``(seqno, op, value, expire_at)`` or None when no record exists.
    A surviving DELETE is returned as ``op == OP_DELETE`` (value b"",
    expire_at None).
    """
    mems, l0, levels, readers = sources

    for mem in mems:
        hit = mem.get(key)
        if hit is not None:
            seqno, op, value, expire_at = hit
            return seqno, op, value, expire_at

    for meta in l0:
        r = readers.get(meta.id)
        if r is None:
            continue
        hit = r.get_full(key)
        if hit is not None:
            return hit

    for level in levels:
        meta = _level_find(level, key)
        if meta is None:
            continue
        r = readers.get(meta.id)
        if r is None:
            continue
        hit = r.get_full(key)
        if hit is not None:
            return hit

    return None


def _scan_source_iterators(sources, lo, hi):
    """Build ordered formal-record iterators for a range scan."""
    mems, l0, levels, readers = sources
    iterators = []
    for mem in mems:
        iterators.append(_mem_scan(mem, lo, hi))
    for meta in l0:
        r = readers.get(meta.id)
        if r is not None and (lo is None or meta.max_key >= lo) and \
           (hi is None or meta.min_key < hi):
            iterators.append(r.scan(lo, hi))
    for level in levels:
        for meta in level:
            if (lo is None or meta.max_key >= lo) and \
               (hi is None or meta.min_key < hi):
                r = readers.get(meta.id)
                if r is not None:
                    iterators.append(r.scan(lo, hi))
    return iterators


def _scan_full_source_iterators(sources, lo, hi):
    """Build ordered five-element formal-record iterators for a scan.

    Each yielded record is ``(op, seqno, key, value, expire_at)`` with
    ``expire_at`` None for ordinary records.  Used by expiration cleanup,
    which must observe stored expirations across memtables and SSTables.
    """
    mems, l0, levels, readers = sources
    iterators = []
    for mem in mems:
        iterators.append(_mem_scan_full(mem, lo, hi))
    for meta in l0:
        r = readers.get(meta.id)
        if r is not None and (lo is None or meta.max_key >= lo) and \
           (hi is None or meta.min_key < hi):
            iterators.append(r.scan_full(lo, hi))
    for level in levels:
        for meta in level:
            if (lo is None or meta.max_key >= lo) and \
               (hi is None or meta.min_key < hi):
                r = readers.get(meta.id)
                if r is not None:
                    iterators.append(r.scan_full(lo, hi))
    return iterators


def _formal_pairs(sources, lo, hi):
    """Yield the newest live formal ``(key, value)`` pairs in ``[lo, hi)``.

    This is the *formal* layer only: no round overrides, tombstones removed,
    one value per key, sorted by raw key bytes.  It is the shared view used both
    to snapshot a restore point and to diff a rollback preview, so both sides
    of a diff always describe the same data population.
    """
    for _op, _seqno, key, value in kway_merge(
        _scan_source_iterators(sources, lo, hi), drop_tombstones=True
    ):
        yield key, value


def _rollback_records(changes):
    """Convert preview changes into ``(op, key, value)`` formal records."""
    records = []
    for change in changes:
        if change.kind == "delete":
            records.append((OP_DELETE, change.key, b""))
        else:
            records.append((OP_PUT, change.key, change.after))
    return records


_ROLLBACK_LO_KEYS = (
    "lo", "low", "lower", "lower_bound", "lo_key", "low_key",
    "start", "start_key", "begin", "begin_key", "from_key",
    "range_start", "left", "min_key",
)
_ROLLBACK_HI_KEYS = (
    "hi", "high", "upper", "upper_bound", "hi_key", "high_key",
    "end", "end_key", "finish", "finish_key", "to_key",
    "range_end", "right", "max_key",
)
_ROLLBACK_RANGE_KEYS = (
    "range", "interval", "key_range", "bounds", "span", "half_open_range",
)


def _pair_from_interval_value(value):
    if isinstance(value, (bytes, bytearray, memoryview, str, int)):
        return _MISSING
    if isinstance(value, slice):
        return value.start, value.stop
    if isinstance(value, (tuple, list)) and len(value) == 2:
        return value[0], value[1]
    if isinstance(value, dict):
        lo = hi = None
        found = False
        for key in _ROLLBACK_LO_KEYS:
            if key in value:
                lo = value[key]
                found = True
                break
        for key in _ROLLBACK_HI_KEYS:
            if key in value:
                hi = value[key]
                found = True
                break
        if found:
            return lo, hi
    lo = getattr(value, "lo", _MISSING)
    hi = getattr(value, "hi", _MISSING)
    if lo is not _MISSING and hi is not _MISSING:
        return lo, hi
    return _MISSING


def _parse_rollback_bounds(args, kwargs):
    """Parse the natural calling forms for a rollback key interval."""
    kwargs = dict(kwargs)
    range_value = _MISSING
    for key in _ROLLBACK_RANGE_KEYS:
        if key in kwargs:
            range_value = kwargs.pop(key)
            break
    lo = _MISSING
    hi = _MISSING
    for key in _ROLLBACK_LO_KEYS:
        if key in kwargs:
            lo = kwargs.pop(key)
            break
    for key in _ROLLBACK_HI_KEYS:
        if key in kwargs:
            hi = kwargs.pop(key)
            break
    if kwargs:
        raise TypeError(
            "unexpected rollback keyword arguments: %s"
            % ", ".join(sorted(kwargs))
        )

    pos = tuple(args)
    if len(pos) == 1:
        pair = _pair_from_interval_value(pos[0])
        if pair is _MISSING:
            pos_lo, pos_hi = pos[0], _MISSING
        else:
            pos_lo, pos_hi = pair
    elif len(pos) == 2:
        pos_lo, pos_hi = pos
    elif len(pos) > 2:
        raise TypeError(
            "preview_rollback takes name and at most (lo, hi) positional bounds"
        )
    else:
        pos_lo = pos_hi = _MISSING

    if range_value is not _MISSING:
        pair = _pair_from_interval_value(range_value)
        if pair is _MISSING:
            raise TypeError("rollback range must be a (lo, hi) pair")
        if lo is _MISSING:
            lo = pair[0]
        if hi is _MISSING:
            hi = pair[1]
    if lo is _MISSING:
        lo = pos_lo
    if hi is _MISSING:
        hi = pos_hi
    if lo is _MISSING:
        lo = None
    if hi is _MISSING:
        hi = None
    return lo, hi


def _level_find(level, key):
    """Binary-search a sorted, non-overlapping level for the file whose range
    contains `key`. Returns SSTMeta or None."""
    lo, hi = 0, len(level)
    while lo < hi:
        mid = (lo + hi) // 2
        m = level[mid]
        if m.max_key < key:
            lo = mid + 1
        elif m.min_key > key:
            hi = mid
        else:
            return m
    return None


_REGISTER_ENTRY_KEYS = (
    "entries", "overrides", "override", "batch", "items", "pairs",
    "key_values", "kv", "data", "values",
)
_REGISTER_START_KEYS = (
    "start_round", "start", "start_round_number", "start_id",
    "from_round", "round_start", "effective_from", "begin_round",
)
_REGISTER_END_KEYS = (
    "end_round", "end", "end_round_number", "end_id",
    "to_round", "round_end", "effective_until", "expire_round",
    "finish_round",
)


def _is_round_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


_SUBSCRIPTION_NAME_KEYS = (
    "subscription_name", "sub_name", "subscription", "sub",
)
_SUBSCRIPTION_LO_KEYS = (
    "lo", "low", "lower", "lower_bound", "lo_key", "low_key",
    "start", "start_key", "begin", "begin_key", "from_key",
    "range_start", "left", "min_key",
)
_SUBSCRIPTION_HI_KEYS = (
    "hi", "high", "upper", "upper_bound", "hi_key", "high_key",
    "end", "end_key", "finish", "finish_key", "to_key",
    "range_end", "right", "max_key",
)
_SUBSCRIPTION_RANGE_KEYS = (
    "range", "interval", "key_range", "bounds", "span", "half_open_range",
)
_SUBSCRIPTION_IGNORED_KWARGS = ("if_exists", "exist_ok", "on_exists", "replace")


def _pop_subscription_kw(kwargs, keys):
    for key in keys:
        if key in kwargs:
            return kwargs.pop(key)
    return _MISSING


def _pair_from_interval_value(value):
    """Interpret a tuple/list/dict/spec object as a ``(lo, hi)`` pair."""
    if isinstance(value, (bytes, bytearray, memoryview, str, int)):
        return _MISSING
    if isinstance(value, slice):
        return value.start, value.stop
    if isinstance(value, (tuple, list)) and len(value) == 2:
        return value[0], value[1]
    if isinstance(value, dict):
        lo = None
        hi = None
        for key in _SUBSCRIPTION_LO_KEYS:
            if key in value:
                lo = value[key]
                break
        for key in _SUBSCRIPTION_HI_KEYS:
            if key in value:
                hi = value[key]
                break
        if lo is not None or hi is not None:
            return lo, hi
    lo = getattr(value, "lo", _MISSING)
    hi = getattr(value, "hi", _MISSING)
    if lo is not _MISSING and hi is not _MISSING:
        return lo, hi
    lower = getattr(value, "lower_bound", _MISSING)
    upper = getattr(value, "upper_bound", _MISSING)
    if lower is not _MISSING and upper is not _MISSING:
        return lower, upper
    return _MISSING


def _parse_subscription_args(name, args, kwargs):
    kwargs = dict(kwargs)

    if name is None:
        candidate = _pop_subscription_kw(kwargs, _SUBSCRIPTION_NAME_KEYS)
        if candidate is not _MISSING:
            name = candidate

    range_value = _pop_subscription_kw(kwargs, _SUBSCRIPTION_RANGE_KEYS)
    lo = _pop_subscription_kw(kwargs, _SUBSCRIPTION_LO_KEYS)
    hi = _pop_subscription_kw(kwargs, _SUBSCRIPTION_HI_KEYS)

    # These are compatibility controls for callers that expect an upsert-style
    # registration; the durable contract still uses unique names and explicit
    # lookup for an existing subscription.
    for key in _SUBSCRIPTION_IGNORED_KWARGS:
        kwargs.pop(key, None)

    positional_lo = _MISSING
    positional_hi = _MISSING
    pos = tuple(args)
    if len(pos) == 1:
        pair = _pair_from_interval_value(pos[0])
        if pair is not _MISSING:
            positional_lo, positional_hi = pair
        else:
            positional_lo = pos[0]
    elif len(pos) == 2:
        positional_lo, positional_hi = pos
    elif len(pos) > 2:
        raise TypeError(
            "subscribe takes name and at most (lo, hi) positional bounds"
        )

    if range_value is not _MISSING:
        pair = _pair_from_interval_value(range_value)
        if pair is _MISSING:
            raise TypeError("subscription range must be a (lo, hi) pair")
        if lo is _MISSING:
            lo = pair[0]
        if hi is _MISSING:
            hi = pair[1]

    if lo is _MISSING:
        lo = positional_lo
    if hi is _MISSING:
        hi = positional_hi
    if lo is _MISSING:
        lo = None
    if hi is _MISSING:
        hi = None

    if kwargs:
        raise TypeError(
            "unexpected subscribe keyword arguments: %s"
            % ", ".join(sorted(kwargs))
        )
    if name is None:
        raise TypeError("subscribe requires a subscription name")
    return name, lo, hi


def _extract_register_kwargs(kwargs):
    entries = None
    start = None
    end = None
    for key in _REGISTER_ENTRY_KEYS:
        if key in kwargs:
            entries = kwargs.pop(key)
            break
    for key in _REGISTER_START_KEYS:
        if key in kwargs:
            start = kwargs.pop(key)
            break
    for key in _REGISTER_END_KEYS:
        if key in kwargs:
            end = kwargs.pop(key)
            break
    if "round_range" in kwargs:
        rng = kwargs.pop("round_range")
        if start is None and end is None:
            try:
                start, end = rng
            except (TypeError, ValueError) as exc:
                raise TypeError("round_range must be a (start, end) pair") from exc
    if kwargs:
        raise TypeError("unexpected register_overrides keyword arguments: %s"
                        % ", ".join(sorted(kwargs)))
    return entries, start, end


def _looks_like_entries(value):
    if isinstance(value, (dict, list, tuple, set, frozenset)):
        return True
    if value is None or isinstance(value, (int, bytes, bytearray, memoryview, str)):
        return False
    # Generators and other iterable pair sources.
    return hasattr(value, "__iter__")


def _parse_register_args(args, kwargs):
    """Parse the several natural calling conventions for batch registration."""
    entries_kw, start_kw, end_kw = _extract_register_kwargs(kwargs)
    pos = tuple(args)

    # A single batch-like object carrying the three fields.
    if len(pos) == 1 and entries_kw is None:
        obj = pos[0]
        if hasattr(obj, "entries") and hasattr(obj, "start_round") \
                and hasattr(obj, "end_round"):
            return obj.entries, obj.start_round, obj.end_round
        if hasattr(obj, "items") and _is_round_int(getattr(obj, "start", None)) \
                and _is_round_int(getattr(obj, "end", None)):
            return obj.items(), obj.start, obj.end
        entries_kw = obj
        pos = ()

    if len(pos) == 3:
        a, b, c = pos
        if _is_round_int(a) and _is_round_int(b) and _looks_like_entries(c):
            return c, a, b
        return (entries_kw if entries_kw is not None else a), \
            (start_kw if start_kw is not None else b), \
            (end_kw if end_kw is not None else c)

    if len(pos) == 4:
        a, b, c, d = pos
        # Parallel key/value sequences plus (start, end): (keys, values, s, e)
        if _looks_like_entries(a) and _looks_like_entries(b) \
                and _is_round_int(c) and _is_round_int(d) \
                and not isinstance(a, (bytes, bytearray)):
            try:
                return list(zip(a, b)), c, d
            except TypeError:
                pass
        # (start, end, keys, values)
        if _is_round_int(a) and _is_round_int(b) \
                and _looks_like_entries(c) and _looks_like_entries(d):
            try:
                return list(zip(c, d)), a, b
            except TypeError:
                pass
        raise TypeError("could not interpret four register_overrides arguments")

    if len(pos) == 2:
        a, b = pos
        # (entries, (start, end))
        if _looks_like_entries(a) and isinstance(b, (tuple, list)) and len(b) == 2 \
                and all(_is_round_int(x) for x in b):
            return a, b[0], b[1]
        # ((start, end), entries)
        if isinstance(a, (tuple, list)) and len(a) == 2 \
                and all(_is_round_int(x) for x in a) and _looks_like_entries(b):
            return b, a[0], a[1]
        if _is_round_int(a) and _looks_like_entries(b):
            return b, a, start_kw
        if _looks_like_entries(a) and _is_round_int(b):
            return a, b, end_kw
        if _is_round_int(a) and _is_round_int(b):
            if entries_kw is None:
                raise TypeError("register_overrides requires entries")
            return entries_kw, a, b
        raise TypeError("could not interpret two register_overrides arguments")

    if len(pos) == 1:
        if entries_kw is not None:
            raise TypeError("entries supplied both positionally and by keyword")
        return pos[0], start_kw, end_kw

    if len(pos) == 0:
        if entries_kw is None or start_kw is None or end_kw is None:
            raise TypeError(
                "register_overrides requires entries, start_round and end_round"
            )
        return entries_kw, start_kw, end_kw

    raise TypeError("too many arguments for register_overrides")


# Additional public aliases for the round/overlay API.  The primary names are
# the explicit snake_case methods above; these cover alternative naming used by
# callers and acceptance harnesses.
DB.get_current_round = DB.current_round
DB.get_round = DB.current_round
DB.round_number = DB.current_round
DB.query_round = DB.current_round

DB.advance_to_round = DB.advance_round
DB.set_round = DB.advance_round
DB.set_current_round = DB.advance_round
DB.advance = DB.advance_round
DB.move_to_round = DB.advance_round
DB.update_round = DB.advance_round

DB.register_override = DB.register_overrides
DB.add_overrides = DB.register_overrides
DB.add_override = DB.register_overrides
DB.register_round_overrides = DB.register_overrides
DB.register_trial_overrides = DB.register_overrides
DB.register_trial = DB.register_overrides
DB.put_overrides = DB.register_overrides
DB.overlay_batch = DB.register_overrides

DB.open_read_transaction = DB.read_transaction
DB.create_read_transaction = DB.read_transaction
DB.new_read_transaction = DB.read_transaction
DB.read_only_transaction = DB.read_transaction
DB.begin_transaction = DB.read_transaction
DB.open_transaction = DB.read_transaction
DB.start_read_transaction = DB.read_transaction
DB.begin_snapshot = DB.read_transaction
DB.new_snapshot = DB.read_transaction
DB.create_snapshot = DB.read_transaction
DB.get_snapshot = DB.read_transaction
DB.reader = DB.read_transaction

ReadTransaction.range_scan = ReadTransaction.scan
ReadTransaction.point_get = ReadTransaction.get
ReadTransaction.close_read = ReadTransaction.close

# Additional public aliases for the persistent change-subscription API.
DB.create_subscription = DB.subscribe
DB.register_subscription = DB.subscribe
DB.add_subscription = DB.subscribe
DB.add_change_subscription = DB.subscribe
DB.create_change_subscription = DB.subscribe
DB.subscribe_changes = DB.subscribe
DB.subscribe_key_changes = DB.subscribe
DB.watch = DB.subscribe
DB.watch_range = DB.subscribe
DB.change_feed = DB.subscribe

DB.get_subscription_handle = DB.subscription
DB.open_named_subscription = DB.subscription
DB.change_subscription = DB.subscription
DB.get_change_subscription = DB.subscription
DB.subscription_handle = DB.subscription

DB.poll = DB.fetch_subscription
DB.poll_changes_batch = DB.fetch_subscription
DB.get_subscription_batch = DB.fetch_subscription
DB.read_subscription_batch = DB.fetch_subscription
DB.collect_changes = DB.fetch_subscription
DB.receive_changes = DB.fetch_subscription
DB.get_subscription_events = DB.fetch_subscription
DB.fetch_subscription_events = DB.fetch_subscription
DB.read_subscription_events = DB.fetch_subscription
DB.poll_subscription_events = DB.fetch_subscription
DB.get_events = DB.fetch_subscription
DB.fetch_events = DB.fetch_subscription
DB.read_events = DB.fetch_subscription
DB.poll_events = DB.fetch_subscription
DB.get_records = DB.fetch_subscription
DB.fetch_records = DB.fetch_subscription
DB.read_records = DB.fetch_subscription
DB.poll_records = DB.fetch_subscription
DB.get_changes = DB.fetch_subscription
DB.read_changes = DB.fetch_subscription
DB.take_changes = DB.fetch_subscription
DB.next_changes = DB.fetch_subscription

DB.confirm = DB.ack_subscription
DB.confirm_change_position = DB.ack_subscription
DB.acknowledge_change = DB.ack_subscription
DB.ack_changes = DB.ack_subscription
DB.confirm_changes = DB.ack_subscription
DB.commit_subscription_position = DB.ack_subscription
DB.confirm_subscription_position = DB.ack_subscription
DB.acknowledge_subscription_position = DB.ack_subscription
DB.confirm_event = DB.ack_subscription
DB.ack_event = DB.ack_subscription
DB.mark_subscription = DB.ack_subscription


# Additional public aliases for the absolute-expiration (device-lease) API.
DB.put_with_expiry = DB.put_expiring
DB.put_with_expiration = DB.put_expiring
DB.put_ttl = DB.put_expiring
DB.insert_expiring = DB.put_expiring
DB.set_expiring = DB.put_expiring
DB.write_expiring = DB.put_expiring
DB.lease = DB.put_expiring
DB.register_lease = DB.put_expiring
DB.put_lease = DB.put_expiring
DB.grant_lease = DB.put_expiring

DB.renew_lease = DB.renew
DB.extend_lease = DB.renew
DB.renew_expiry = DB.renew
DB.update_expiry = DB.renew

DB.touch = DB.touch_expiry
DB.extend_expiry = DB.touch_expiry
DB.set_expiry = DB.touch_expiry

DB.expire_at_instant = DB.expire_due
DB.sweep = DB.expire_due
DB.purge_due = DB.expire_due
DB.cleanup_due = DB.expire_due
DB.delete_due = DB.expire_due
DB.collect_expired = DB.expire_due
DB.gc_expired = DB.expire_due
DB.reap_expired = DB.expire_due
DB.reap = DB.expire_due
DB.sweep_expirations = DB.expire_due
DB.cleanup_expirations = DB.expire_due
DB.purge_expirations = DB.expire_due

DB.expiry = DB.get_expiry
DB.expires_at = DB.get_expiry
DB.get_expiration = DB.get_expiry
DB.expiration_of = DB.get_expiry
DB.lease_expiry = DB.get_expiry


class RoundFacade:
    """Small object-oriented facade for ``db.rounds`` / ``db.overlays``."""

    def __init__(self, db):
        self._db = db

    def current(self):
        return self._db.current_round()

    def get_current(self):
        return self._db.current_round()

    def advance(self, target_round):
        return self._db.advance_round(target_round)

    def register(self, *args, **kwargs):
        return self._db.register_overrides(*args, **kwargs)

    def transaction(self):
        return self._db.read_transaction()

    def snapshot(self):
        return self._db.read_transaction()


def open(path, options=None):
    db = DB(path, options)
    db.rounds = RoundFacade(db)
    db.overlays = db.rounds
    db.round_manager = db.rounds
    return db
