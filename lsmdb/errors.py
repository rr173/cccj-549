"""Exception hierarchy for lsmdb."""


class LSMDBError(Exception):
    """Base class for all lsmdb errors."""


class CorruptionError(LSMDBError):
    """On-disk data failed an integrity check (CRC, magic, footer)."""


class DatabaseLockedError(LSMDBError):
    """Another process already holds the directory lock."""


class ClosedError(LSMDBError):
    """Operation attempted on a closed database."""


class RoundError(LSMDBError, ValueError):
    """Base class for sampling-round and temporary-overlay errors."""


class InvalidRoundError(RoundError):
    """A round number is negative, non-integer, or moves backwards."""


class OverlayError(RoundError):
    """A round-overlay batch is invalid (empty, duplicate key, bad range)."""
