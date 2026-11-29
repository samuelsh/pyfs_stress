"""Reproducer for a suspected rename atomicity violation (docs/MILESTONES.md, M6, lab 10:09:52).

POSIX rename(2): when the new path exists it is replaced atomically, with no point at which another process finds
it missing. Through mount A, fresh files are renamed from src/ over dst/X in a loop; through mount B, dst/X is
renamed to dst/Y and back. Only B ever takes X away, and it puts it back before its next rename of X, so none of
B's renames may fail: ENOENT there means a rename-over left a moment with no X.

With --hold, a third process keeps opening dst/X through mount A. The Linux NFS client then replaces an open target
in two steps (silly-rename it to .nfsXXXX, then rename over the freed name), which leaves exactly such a moment.

    rename_atomicity.py MOUNT_A MOUNT_B [--duration SECONDS] [--hold]

MOUNT_A and MOUNT_B are mounts of the same export, e.g. through two VIPs. Exits 1 if any rename failed.
"""
import argparse
import errno
import multiprocessing
import os
import sys
import time
from contextlib import suppress

KEPT_ERRORS = 20


def _create(path):
    os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o644))


def _failure(op, e):
    return f"{time.strftime('%H:%M:%S')}.{int(time.time() * 1000) % 1000:03d} {op}: " \
           f"{errno.errorcode.get(e.errno, e.errno)} {e.strerror}"


def _rename_over(base, deadline, results):
    src, dst = f'{base}/src/s', f'{base}/dst/X'
    renames, failures = 0, []
    while time.monotonic() < deadline:
        try:
            _create(src)
            os.rename(src, dst)
            renames += 1
        except OSError as e:
            failures.append(_failure('src/s -> dst/X', e))
    results.put(('rename over dst/X', renames, failures))


def _away_and_back(base, deadline, results):
    x, y = f'{base}/dst/X', f'{base}/dst/Y'
    renames, failures = 0, []
    while time.monotonic() < deadline:
        try:
            os.rename(x, y)
            renames += 1
        except OSError as e:
            failures.append(_failure('dst/X -> dst/Y', e))
            continue  # Y was not created, so there is nothing to move back
        try:
            os.rename(y, x)
            renames += 1
        except OSError as e:
            failures.append(_failure('dst/Y -> dst/X', e))
    results.put(('rename dst/X away and back', renames, failures))


def _hold_open(base, deadline, results):
    opens = 0
    while time.monotonic() < deadline:
        try:
            fd = os.open(f'{base}/dst/X', os.O_RDONLY)
        except FileNotFoundError:  # moved away by the other loop
            continue
        time.sleep(0.001)
        os.close(fd)
        opens += 1
    results.put(('hold dst/X open (opens)', opens, []))


def run(mount_a, mount_b, duration, name='rename_atomicity', hold=False):
    """[(side, operations, failures)] after `duration` seconds of the loops."""
    a, b = f'{mount_a}/{name}', f'{mount_b}/{name}'
    for d in ('src', 'dst'):
        os.makedirs(f'{a}/{d}', exist_ok=True)
    for leftover in ('src/s', 'dst/Y'):
        with suppress(FileNotFoundError):
            os.unlink(f'{a}/{leftover}')
    _create(f'{a}/dst/X')
    results = multiprocessing.Queue()
    deadline = time.monotonic() + duration
    procs = [multiprocessing.Process(target=_rename_over, args=(a, deadline, results)),
             multiprocessing.Process(target=_away_and_back, args=(b, deadline, results))]
    if hold:
        procs.append(multiprocessing.Process(target=_hold_open, args=(a, deadline, results)))
    for p in procs:
        p.start()
    outcomes = [results.get() for _ in procs]
    for p in procs:
        p.join()
    return outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('mount_a')
    parser.add_argument('mount_b')
    parser.add_argument('--duration', type=float, default=60)
    parser.add_argument('--hold', action='store_true', help="keep opening dst/X through MOUNT_A")
    args = parser.parse_args()
    failed = False
    for side, ops, failures in run(args.mount_a, args.mount_b, args.duration, hold=args.hold):
        print(f"{side}: {ops} operations, {len(failures)} failed")
        for failure in failures[:KEPT_ERRORS]:
            print(f"  {failure}")
        failed = failed or bool(failures)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
