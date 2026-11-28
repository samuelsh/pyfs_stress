import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'tools'))

from find_lost_truncates import find_lost_truncates, parse  # noqa: E402


def line(ts, action, data):
    return (f"2026-11-28 {ts},000;DEBUG - [b'host1:0x2d6f07']: finished 0df85dfb, result: success | {action} | /d/f | "
            f"data: {data} | 2026/11/28 {ts}.000000 | /mnt/VFS_STRESS_10.0.0.1\n")


def test_flags_truncate_whose_size_never_changed(tmp_path):
    log = tmp_path / 'controller_debug.log'
    log.write_text(
        line('03:53:20', 'truncate', {'ino': 7, 'seen_size': 100, 'size': 1 << 40, 'uuid': 'a', 'tid': 1})
        + "2026-11-28 03:53:21,000;DEBUG - unrelated line\n"
        + line('03:54:29', 'read', {'ino': 7, 'seen_size': 100, 'hash': 1, 'offset': 0, 'chunk_size': 0}))
    found = list(find_lost_truncates(parse(str(log))))
    assert len(found) == 1
    assert found[0][0]['pid'] == 0x2d6f07


def test_ignores_operation_that_overlapped_the_truncate(tmp_path):
    log = tmp_path / 'controller_debug.log'
    log.write_text(
        line('03:53:20', 'truncate', {'ino': 7, 'seen_size': 100, 'size': 50})
        + line('03:53:21', 'write', {'ino': 7, 'seen_size': 100, 'duration': 2.0}))
    assert not list(find_lost_truncates(parse(str(log))))


def test_ignores_truncate_a_write_overlapped_whichever_finished_first(tmp_path):
    """Lab 18:48:25: a write finished with the 35 s truncate and was logged first; it landed after the truncate and
    restored the old size, which the next read saw."""
    after = line('03:54:29', 'read', {'ino': 7, 'seen_size': 100, 'hash': 1, 'offset': 0, 'chunk_size': 0})
    truncate = line('03:53:20', 'truncate', {'ino': 7, 'seen_size': 100, 'size': 50, 'duration': 30.0})
    write = line('03:53:20', 'write', {'ino': 7, 'seen_size': 100, 'duration': 20.0})
    for first, second in ((write, truncate), (truncate, write)):
        log = tmp_path / 'controller_debug.log'
        log.write_text(first + second + after)
        assert not list(find_lost_truncates(parse(str(log))))


def test_ignores_truncate_that_took_effect(tmp_path):
    log = tmp_path / 'controller_debug.log'
    log.write_text(
        line('03:53:20', 'truncate', {'ino': 7, 'seen_size': 100, 'size': 50})
        + line('03:54:29', 'stat', {'ino': 7, 'seen_size': 50}))
    assert not list(find_lost_truncates(parse(str(log))))
