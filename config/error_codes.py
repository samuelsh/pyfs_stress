"""
This file provides internal error codes for any error that raises DynamoException
"""

__author__ = 'samuels'

SAMEFILE = 0x100  # attempt to move file to itself from different mount points (devices)
NO_TARGET = 0x101  # Target not specified
MAX_DIR_SIZE = 0x102  # Directory entry reached max size limit
ZERO_SIZE = 0x103  # Empty file. Can happen due to raise, when process trying to read file, which is still empty
HASHERR = 0x104  # Data pattern validation after writing on disk failed
TIDERR = 0x105  # TID mismatch
ENOTONDISK = 0x106   # Not on disk when expected
DIR_NOTONDISK_OK = 0x107
FILE_NOTONDISK_OK = 0x108
LOCK_CONTENTION = 0x109  # Non-blocking byte-range lock is held by another process
UNLOCK_FAILED = 0x10A  # Lock server did not grant an unlock (Linux turns NLM4_STALE_FH into ENOLCK)
UNSUPPORTED = 0x10B  # Operation not supported by the client OS, mount, or server (e.g. xattrs on NFSv3/SMB)
