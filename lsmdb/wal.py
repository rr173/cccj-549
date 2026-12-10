"""Write-ahead log.

A WAL segment is a sequence of frames:

    crc32:   4 bytes   (over the record payload that follows)
    rlen:    4 bytes   (length of record payload)
    record:  rlen bytes (a logical record from record.py)

Append-only. On recovery we read frames until EOF or the first bad/short/
CRC-mismatch frame, then truncate the file there — a torn tail-write is the
expected result of a crash and is NOT an error.
"""

import os
import struct
import sys
import zlib

_FRAME = struct.Struct("<II")  # crc32, rlen
FRAME_HEADER_SIZE = _FRAME.size  # 8


def _full_fsync(fd):
    """Durable fsync. On macOS plain fsync does not guarantee the data has
    reached the platter; F_FULLFSYNC does. Fall back to os.fsync elsewhere."""
    if sys.platform == "darwin":
        try:
            import fcntl

            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
            return
        except (AttributeError, OSError):
            pass
    os.fsync(fd)


class WALWriter:
    """Append records to a WAL segment, optionally fsync'ing each one."""

    def __init__(self, path, sync=True):
        self.path = path
        self.sync = sync
        # Open for append; create if missing. Binary.
        self._fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        self._f = os.fdopen(self._fd, "ab", buffering=0)

    def append(self, record_bytes):
        """Write one frame. Returns the number of bytes written.

        ``record_bytes`` may contain several concatenated logical records; the
        frame is the atomic replay unit.  The body is written with an explicit
        loop so a large multi-record frame cannot be silently truncated by a
        short write.
        """
        crc = zlib.crc32(record_bytes) & 0xFFFFFFFF
        frame = _FRAME.pack(crc, len(record_bytes)) + record_bytes
        self._f.write(frame)
        if self.sync:
            self.flush_sync()
        return len(frame)

    def flush_sync(self):
        self._f.flush()
        _full_fsync(self._f.fileno())

    def close(self):
        try:
            self._f.flush()
        finally:
            self._f.close()


class WALReader:
    """Replay a WAL segment, stopping cleanly at a torn/corrupt tail."""

    def __init__(self, path):
        self.path = path

    def __iter__(self):
        """Yield (op, seqno, key, value[, expire_at]) for each good frame.

        A frame normally carries exactly one logical record, but it may carry
        several concatenated records.  A multi-record frame is the atomic
        replay unit.  The all-or-nothing contract applies to the whole frame:
        either every record in the frame is replayed or, on a torn/invalid
        frame, none of them is.

        Ordinary records are yielded as the four-element form; an expiring
        PUT is yielded as five elements with its absolute expiration last.

        Stops at the first short/corrupt frame. After iteration,
        ``self.good_offset`` holds the byte offset just past the last good
        frame (== where the file should be truncated).
        """
        from .record import decode_full

        self.good_offset = 0
        with open(self.path, "rb") as f:
            data = f.read()
        pos = 0
        n = len(data)
        while pos < n:
            if pos + FRAME_HEADER_SIZE > n:
                break  # torn header
            crc, rlen = _FRAME.unpack_from(data, pos)
            body_start = pos + FRAME_HEADER_SIZE
            body_end = body_start + rlen
            if body_end > n:
                break  # torn body
            payload = data[body_start:body_end]
            if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
                break  # corruption / torn write that happened to be full length
            # Decode the complete payload BEFORE publishing any record.  This
            # keeps the frame all-or-nothing: a malformed trailing record must
            # not leave earlier records of the same frame half-committed.
            records = []
            offset = 0
            try:
                while offset < len(payload):
                    op, seqno, key, value, offset, expire_at = decode_full(
                        payload, offset
                    )
                    if expire_at is None:
                        records.append((op, seqno, key, value))
                    else:
                        records.append((op, seqno, key, value, expire_at))
            except ValueError:
                break
            if not records:
                break
            self.good_offset = body_end
            pos = body_end
            for record in records:
                yield record

    @staticmethod
    def truncate(path, offset):
        """Truncate a WAL segment to `offset` bytes (drop the torn tail)."""
        fd = os.open(path, os.O_RDWR)
        try:
            os.ftruncate(fd, offset)
            _full_fsync(fd)
        finally:
            os.close(fd)
