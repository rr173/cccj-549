"""Manifest — the catalog of live state, the single commit point.

Written atomically: serialize JSON -> write MANIFEST.tmp -> fsync ->
os.replace("MANIFEST.tmp", "MANIFEST") -> fsync the directory. os.replace is
atomic on POSIX and Windows.

Bytes keys are base64-encoded so JSON stays valid. One backup MANIFEST.bak is
kept for forensic recovery.
"""

import base64
import copy
import json
import os

from .sstable import _fsync_dir
from .wal import _full_fsync

MANIFEST_NAME = "MANIFEST"
MANIFEST_TMP = "MANIFEST.tmp"
MANIFEST_BAK = "MANIFEST.bak"


def _b64(b):
    return base64.b64encode(b).decode("ascii") if b is not None else None


def _unb64(s):
    return base64.b64decode(s.encode("ascii")) if s is not None else None


class SSTMeta:
    """Metadata describing one live SSTable file."""

    __slots__ = ("id", "min_key", "max_key", "seqlo", "seqhi", "n")

    def __init__(self, id, min_key, max_key, seqlo, seqhi, n):
        self.id = id
        self.min_key = min_key
        self.max_key = max_key
        self.seqlo = seqlo
        self.seqhi = seqhi
        self.n = n

    def to_dict(self):
        return {
            "id": self.id,
            "min": _b64(self.min_key),
            "max": _b64(self.max_key),
            "seqlo": self.seqlo,
            "seqhi": self.seqhi,
            "n": self.n,
        }

    @classmethod
    def from_dict(cls, d):
        return cls(
            d["id"],
            _unb64(d["min"]),
            _unb64(d["max"]),
            d["seqlo"],
            d["seqhi"],
            d["n"],
        )

    def filename(self):
        return "sst_%06d.sst" % self.id

    def overlaps(self, lo, hi):
        """Does this file's key range overlap [lo, hi] (inclusive)?"""
        if self.min_key is None:
            return False
        return not (self.max_key < lo or self.min_key > hi)


class Manifest:
    """The in-memory catalog. ``levels`` is a list of lists of SSTMeta.

    Level 0 may contain overlapping files (ordered newest-first by convention).
    Levels >= 1 contain non-overlapping files sorted by key range.
    """

    VERSION = 1

    def __init__(self, dir_path):
        self.dir = dir_path
        self.next_seqno = 0
        self.next_file_id = 0
        # WAL segments with id < log_number are obsolete (their data is durable
        # in SSTables referenced by this manifest). Recovery skips them. This is
        # the LevelDB/RocksDB "log number" mechanism and is what makes a crash
        # between "manifest saved" and "old WAL deleted" safe: the stale WAL is
        # ignored on recovery instead of being replayed over newer SSTables.
        self.log_number = 0
        self.levels = [[]]  # at least L0 exists

    # ---- construction helpers ------------------------------------------
    def alloc_file_id(self):
        fid = self.next_file_id
        self.next_file_id += 1
        return fid

    def alloc_seqno(self):
        s = self.next_seqno
        self.next_seqno += 1
        return s

    def ensure_level(self, n):
        while len(self.levels) <= n:
            self.levels.append([])

    def all_metas(self):
        for level in self.levels:
            for m in level:
                yield m

    def live_filenames(self):
        return {m.filename() for m in self.all_metas()}

    def level_bytes_estimate(self, n, avg_record_bytes=64):
        if n >= len(self.levels):
            return 0
        return sum(m.n for m in self.levels[n]) * avg_record_bytes

    # ---- persistence ----------------------------------------------------
    def to_dict(self):
        return {
            "version": self.VERSION,
            "next_seqno": self.next_seqno,
            "next_file_id": self.next_file_id,
            "log_number": self.log_number,
            "levels": [[m.to_dict() for m in level] for level in self.levels],
        }

    def save(self):
        """Atomic whole-file rewrite with a forensic backup."""
        path = os.path.join(self.dir, MANIFEST_NAME)
        tmp = os.path.join(self.dir, MANIFEST_TMP)
        bak = os.path.join(self.dir, MANIFEST_BAK)

        # keep a backup of the current manifest before we replace it
        if os.path.exists(path):
            try:
                with open(path, "rb") as src:
                    cur = src.read()
                with open(bak, "wb") as dst:
                    dst.write(cur)
                    dst.flush()
                    _full_fsync(dst.fileno())
            except OSError:
                pass

        data = json.dumps(self.to_dict()).encode("utf-8")
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            _full_fsync(f.fileno())
        os.replace(tmp, path)
        _fsync_dir(self.dir)

    @classmethod
    def load(cls, dir_path):
        """Load MANIFEST, falling back to MANIFEST.bak if primary is unreadable.
        Returns None if neither exists/parses."""
        for name in (MANIFEST_NAME, MANIFEST_BAK):
            p = os.path.join(dir_path, name)
            if not os.path.exists(p):
                continue
            try:
                with open(p, "rb") as f:
                    d = json.loads(f.read().decode("utf-8"))
            except (OSError, ValueError):
                continue
            m = cls(dir_path)
            m.next_seqno = d["next_seqno"]
            m.next_file_id = d["next_file_id"]
            m.log_number = d.get("log_number", 0)
            m.levels = [
                [SSTMeta.from_dict(x) for x in level] for level in d["levels"]
            ]
            if not m.levels:
                m.levels = [[]]
            return m
        return None

    def clone(self):
        return copy.deepcopy(self)
