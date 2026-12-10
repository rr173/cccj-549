"""Exception hierarchy for lsmdb."""


class LSMDBError(Exception):
    """Base class for all lsmdb errors."""


class CorruptionError(LSMDBError):
    """On-disk data failed an integrity check (CRC, magic, footer)."""


class DatabaseLockedError(LSMDBError):
    """Another process already holds the directory lock."""


class ClosedError(LSMDBError):
    """Operation attempted on a closed database."""
