"""
Byte range locking for vfs_stress test suite - 2018 (c) samuel
"""
import fcntl


class FLock(object):
    def __init__(self, locking_type="native"):
        self.lockf = fcntl.lockf if locking_type == "native" else self._lock_stub

    @staticmethod
    def _lock_stub(*args):
        pass
