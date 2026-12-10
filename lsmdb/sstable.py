"""Sorted String Table — sorted, immutable on-disk file.

Layout, in write order:

    [ DATA BLOCK 0 ]   sequence of logical records, sorted by key
    [ DATA BLOCK 1 ]
    ...
    [ BLOOM FILTER ]   serialized BloomFilter
    [ SPARSE INDEX ]   one entry per block: (first_key, offset, length)
    [ FOOTER ]         fixed 40 bytes

Footer (fixed size so it can be read by seeking to filesize - 40):

    magic:      8 bytes  b"LSMDBSST"
    bloom_off:  8 bytes
    bloom_len:  8 bytes
    index_off:  8 bytes
    index_len:  8 bytes
"""

import os
import struct
import threading

from .bloom import BloomFilter
from .errors import CorruptionError
from .record import decode, decode_full, encode
from .wal import _full_fsync

MAGIC = b"LSMDBSST"
_FOOTER = struct.Struct("<8sQQQQ")
FOOTER_SIZE = _FOOTER.size  # 8 + 8*4 = 40

_INDEX_ENTRY = struct.Struct("<IQI")  # klen, block_offset, block_len


class SSTableWriter:
    """Write records in strictly increasing key order, then finalize."""

    def __init__(self, path, block_size=4096):
        self.path = path
        self.block_size = block_size
        self._tmp = path + ".tmp"
        self._f = open(self._tmp, "wb")
        self._offset = 0
        self._block_buf = bytearray()
        self._block_first_key = None
        self._index = []  # list of (first_key, offset, length)
        self._last_key = None
        self.num_entries = 0
        self.smallest_seqno = None
        self.largest_seqno = None
        self.min_key = None
        self.max_key = None
        self._finalized = False

    def add(self, op, seqno, key, value, expire_at=None):
        if self._last_key is not None and key <= self._last_key:
            raise ValueError(
                "SSTableWriter.add requires strictly increasing keys: "
                "%r after %r" % (key, self._last_key)
            )
        self._last_key = key
        if self.min_key is None:
            self.min_key = key
        self.max_key = key
        if self.smallest_seqno is None or seqno < self.smallest_seqno:
            self.smallest_seqno = seqno
        if self.largest_seqno is None or seqno > self.largest_seqno:
            self.largest_seqno = seqno
        self.num_entries += 1

        rec = encode(op, seqno, key, value, expire_at=expire_at)
        if self._block_first_key is None:
            self._block_first_key = key
        self._block_buf += rec
        if len(self._block_buf) >= self.block_size:
            self._flush_block()

    def add_record(self, rec_tuple):
        """Convenience: rec_tuple = (op, seqno, key, value[, expire_at])."""
        if len(rec_tuple) == 5:
            op, seqno, key, value, expire_at = rec_tuple
            self.add(op, seqno, key, value, expire_at)
        else:
            op, seqno, key, value = rec_tuple
            self.add(op, seqno, key, value)

    def _flush_block(self):
        if not self._block_buf:
            return
        offset = self._offset
        length = len(self._block_buf)
        self._f.write(self._block_buf)
        self._offset += length
        self._index.append((self._block_first_key, offset, length))
        self._block_buf = bytearray()
        self._block_first_key = None

    def finalize(self, bloom):
        """Write bloom + index + footer, fsync, atomically rename into place."""
        if self._finalized:
            raise RuntimeError("already finalized")
        self._flush_block()

        bloom_off = self._offset
        bloom_bytes = bloom.to_bytes()
        self._f.write(bloom_bytes)
        self._offset += len(bloom_bytes)
        bloom_len = len(bloom_bytes)

        index_off = self._offset
        index_buf = bytearray()
        for first_key, offset, length in self._index:
            index_buf += _INDEX_ENTRY.pack(len(first_key), offset, length)
            index_buf += first_key
        self._f.write(index_buf)
        self._offset += len(index_buf)
        index_len = len(index_buf)

        footer = _FOOTER.pack(MAGIC, bloom_off, bloom_len, index_off, index_len)
        self._f.write(footer)
        self._offset += len(footer)

        self._f.flush()
        _full_fsync(self._f.fileno())
        self._f.close()
        os.replace(self._tmp, self.path)
        _fsync_dir(os.path.dirname(self.path) or ".")
        self._finalized = True

    def abort(self):
        try:
            self._f.close()
        except Exception:
            pass
        try:
            os.remove(self._tmp)
        except OSError:
            pass


def _fsync_dir(path):
    """fsync a directory so a rename is durable. No-op where unsupported."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        _full_fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class SSTableReader:
    """Lazy reader. Caches footer/index/bloom; reads blocks on demand.

    Thread-safety / lifetime: an SSTable file is immutable, but the DB retires
    a reader when compaction obsoletes its file. A retire that races an
    in-flight ``get``/``scan`` (which reads blocks lazily, outside the DB lock)
    must NOT pull the file handle out from under that reader. We therefore
    reference-count: ``acquire()`` pins the reader for the duration of a read,
    ``release()`` unpins, and ``close()`` only physically closes the fd once no
    reads are in flight (refcount back to zero). Block reads also take a small
    lock so two concurrent readers can't interleave seek+read on one fd.
    """

    def __init__(self, path):
        self.path = path
        self._f = open(path, "rb")
        self._f.seek(0, os.SEEK_END)
        self.file_size = self._f.tell()
        if self.file_size < FOOTER_SIZE:
            self._f.close()
            raise CorruptionError("file too small to be an SSTable: %s" % path)
        # Refcount / close coordination. _refs counts in-flight readers; a
        # close() requested while _refs > 0 is deferred (sets _close_pending)
        # and executed by the last release().
        self._io_lock = threading.Lock()
        self._refs = 0
        self._close_pending = False
        self._closed = False
        try:
            self._read_footer()
            self._read_bloom()
            self._read_index()
        except CorruptionError:
            self._f.close()
            raise
        except (ValueError, struct.error) as e:
            # Any low-level parse failure (bad bloom magic, malformed index
            # entry, short read) on disk data is corruption — surface it as
            # CorruptionError, never a bare ValueError, so callers and the
            # documented contract stay consistent.
            self._f.close()
            raise CorruptionError(
                "corrupt SSTable %s: %s" % (path, e)
            ) from e
        except Exception:
            self._f.close()
            raise

    # ---- lifetime ------------------------------------------------------
    def acquire(self):
        """Pin this reader for an in-flight read. Returns False if it is
        already closed (caller should skip it)."""
        with self._io_lock:
            if self._closed:
                return False
            self._refs += 1
            return True

    def release(self):
        """Release a pin; perform a deferred close if this was the last one."""
        do_close = False
        with self._io_lock:
            if self._refs > 0:
                self._refs -= 1
            if self._refs == 0 and self._close_pending and not self._closed:
                self._closed = True
                do_close = True
        if do_close:
            self._f.close()

    def _read_footer(self):
        self._f.seek(self.file_size - FOOTER_SIZE)
        footer = self._f.read(FOOTER_SIZE)
        magic, b_off, b_len, i_off, i_len = _FOOTER.unpack(footer)
        if magic != MAGIC:
            raise CorruptionError("bad SSTable magic in %s" % self.path)
        if (
            b_off + b_len > self.file_size
            or i_off + i_len > self.file_size
            or b_off < 0
            or i_off < 0
        ):
            raise CorruptionError("footer offsets out of range in %s" % self.path)
        self._bloom_off, self._bloom_len = b_off, b_len
        self._index_off, self._index_len = i_off, i_len

    def _read_bloom(self):
        self._f.seek(self._bloom_off)
        buf = self._f.read(self._bloom_len)
        self.bloom = BloomFilter.from_bytes(buf)

    def _read_index(self):
        self._f.seek(self._index_off)
        buf = self._f.read(self._index_len)
        if len(buf) != self._index_len:
            raise ValueError("short index read")
        self.index = []  # list of (first_key, offset, length)
        pos = 0
        n = len(buf)
        while pos < n:
            if pos + _INDEX_ENTRY.size > n:
                raise ValueError("truncated index entry header")
            klen, offset, length = _INDEX_ENTRY.unpack_from(buf, pos)
            pos += _INDEX_ENTRY.size
            if pos + klen > n:
                raise ValueError("index entry key length out of range")
            if offset < 0 or length < 0 or offset + length > self.file_size:
                raise ValueError("index block pointer out of range")
            key = bytes(buf[pos:pos + klen])
            pos += klen
            self.index.append((key, offset, length))
        if not self.index:
            self.min_key = None
            self.max_key = None
        else:
            self.min_key = self.index[0][0]
            # max_key requires scanning the last block's last record
            self.max_key = self._last_key_of_last_block()
        self.num_entries = None  # not stored; computed lazily if needed

    def _last_key_of_last_block(self):
        if not self.index:
            return None
        _, offset, length = self.index[-1]
        block = self._read_block(offset, length)
        last_key = None
        pos = 0
        n = len(block)
        while pos < n:
            op, seqno, key, value, pos = decode(block, pos)[:5]
            last_key = key
        return last_key

    def _read_block(self, offset, length):
        # seek+read must be atomic w.r.t. other threads sharing this fd.
        with self._io_lock:
            self._f.seek(offset)
            return self._f.read(length)

    def _find_block(self, key):
        """Binary search the sparse index for the block that could contain
        `key`: the last block whose first_key <= key."""
        idx = self.index
        lo, hi = 0, len(idx)
        # find rightmost block with first_key <= key
        result = -1
        while lo < hi:
            mid = (lo + hi) // 2
            if idx[mid][0] <= key:
                result = mid
                lo = mid + 1
            else:
                hi = mid
        return result

    @staticmethod
    def _strip_expire(decoded):
        """Normalize a 5- or 6-element decoded record to the historical
        three-element value tuple ``(seqno, op, value)`` for point reads."""
        if len(decoded) == 6:
            op, seqno, _key, value, _pos, _expire = decoded
        else:
            op, seqno, _key, value, _pos = decoded
        return seqno, op, value

    def get(self, key):
        """Return (seqno, op, value) or None. Bloom-gated.

        The expiration of an expiring PUT is not part of this tuple; use
        :meth:`get_full` when the caller (expiration cleanup) needs it.
        """
        if self.min_key is None:
            return None
        if key < self.min_key or key > self.max_key:
            return None
        if key not in self.bloom:
            return None
        bi = self._find_block(key)
        if bi < 0:
            return None
        _, offset, length = self.index[bi]
        block = self._read_block(offset, length)
        pos = 0
        n = len(block)
        while pos < n:
            decoded = decode(block, pos)
            _op, _seq, k, value, pos = decoded[:5]
            if k == key:
                return self._strip_expire(decoded)
            if k > key:
                return None
        return None

    def get_full(self, key):
        """Return (seqno, op, value, expire_at) or None. Bloom-gated.

        ``expire_at`` is None for ordinary version-1 records.
        """
        if self.min_key is None:
            return None
        if key < self.min_key or key > self.max_key:
            return None
        if key not in self.bloom:
            return None
        bi = self._find_block(key)
        if bi < 0:
            return None
        _, offset, length = self.index[bi]
        block = self._read_block(offset, length)
        pos = 0
        n = len(block)
        while pos < n:
            op, seqno, k, value, pos, expire_at = decode_full(block, pos)
            if k == key:
                return seqno, op, value, expire_at
            if k > key:
                return None
        return None

    def iter_all(self):
        """Yield (op, seqno, key, value) for every record, in key order."""
        for _, offset, length in self.index:
            block = self._read_block(offset, length)
            pos = 0
            n = len(block)
            while pos < n:
                op, seqno, key, value, pos = decode(block, pos)[:5]
                yield op, seqno, key, value

    def iter_all_full(self):
        """Yield (op, seqno, key, value, expire_at) for every record, in key
        order.  ``expire_at`` is None for ordinary version-1 records."""
        for _, offset, length in self.index:
            block = self._read_block(offset, length)
            pos = 0
            n = len(block)
            while pos < n:
                op, seqno, key, value, pos, expire_at = decode_full(block, pos)
                yield op, seqno, key, value, expire_at

    def scan(self, lo, hi):
        """Yield (op, seqno, key, value) for keys in [lo, hi), sorted.

        lo/hi may be None for open-ended.
        """
        if not self.index:
            return
        # find starting block
        if lo is None:
            start_bi = 0
        else:
            start_bi = self._find_block(lo)
            if start_bi < 0:
                start_bi = 0
        for bi in range(start_bi, len(self.index)):
            first_key = self.index[bi][0]
            if hi is not None and first_key >= hi:
                break
            _, offset, length = self.index[bi]
            block = self._read_block(offset, length)
            pos = 0
            n = len(block)
            while pos < n:
                op, seqno, key, value, pos = decode(block, pos)[:5]
                if lo is not None and key < lo:
                    continue
                if hi is not None and key >= hi:
                    return
                yield op, seqno, key, value

    def scan_full(self, lo, hi):
        """Yield (op, seqno, key, value, expire_at) for keys in [lo, hi),
        sorted.  ``expire_at`` is None for ordinary records."""
        if not self.index:
            return
        # find starting block
        if lo is None:
            start_bi = 0
        else:
            start_bi = self._find_block(lo)
            if start_bi < 0:
                start_bi = 0
        for bi in range(start_bi, len(self.index)):
            first_key = self.index[bi][0]
            if hi is not None and first_key >= hi:
                break
            _, offset, length = self.index[bi]
            block = self._read_block(offset, length)
            pos = 0
            n = len(block)
            while pos < n:
                op, seqno, key, value, pos, expire_at = decode_full(block, pos)
                if lo is not None and key < lo:
                    continue
                if hi is not None and key >= hi:
                    return
                yield op, seqno, key, value, expire_at

    def close(self):
        """Close the underlying fd. If reads are in flight, the physical close
        is deferred until the last in-flight read releases its pin, so a
        concurrent get/scan never reads from a closed handle."""
        do_close = False
        with self._io_lock:
            if self._closed:
                return
            if self._refs > 0:
                self._close_pending = True  # last release() will close
                return
            self._closed = True
            do_close = True
        if do_close:
            try:
                self._f.close()
            except Exception:
                pass
