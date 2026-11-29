#!/usr/bin/env python3
"""
Scan logs/controller_debug.log for truncates that reported success but did not take effect: an operation that
started after the truncate finished still saw the pre-truncate size of the same inode, with no other truncate of that
inode in between.

Usage: tools/find_lost_truncates.py [logs/controller_debug.log]
"""
import ast
import datetime
import re
import sys

CLIENT_TS_FORMAT = '%Y/%m/%d %H:%M:%S.%f'

LINE = re.compile(r"^(\S+ \S+);DEBUG - \[b'[^']+:0x([0-9a-f]+)'\]: finished \S+, result: success \| (\w+) \| (\S+) \| "
                  r"data: (\{.*\}) \| (\S+ \S+) \| (\S+)$")


def parse(path):
    with open(path) as f:
        for line in f:
            m = LINE.match(line.rstrip('\n'))
            if not m:
                continue
            logged, worker, action, target, data, client_ts, mount = m.groups()
            data = ast.literal_eval(data)
            if 'ino' in data:
                end = datetime.datetime.strptime(client_ts, CLIENT_TS_FORMAT)
                start = end - datetime.timedelta(seconds=data.get('duration', 0))
                yield {'logged': logged, 'pid': int(worker, 16), 'action': action, 'target': target, 'data': data,
                       'client_ts': client_ts, 'start': start, 'end': end, 'mount': mount}


def find_lost_truncates(ops):
    """A write of the inode that overlapped the truncate may have landed after it and restored the size, so such a
    truncate is not judged, whether the write was logged before or after it."""
    pending = {}  # ino -> last truncate of that inode
    write_end = {}  # ino -> latest end of a write of that inode
    for op in ops:
        ino = op['data']['ino']
        if op['action'] == 'truncate':
            if ino not in write_end or write_end[ino] < op['start']:
                pending[ino] = op
            else:
                pending.pop(ino, None)
            continue
        if op['action'] == 'write':
            write_end[ino] = max(write_end.get(ino, op['end']), op['end'])
        prev = pending.get(ino)
        if prev is None:
            continue
        if op['start'] <= prev['end']:  # overlapped the truncate, may have looked before it ran
            if op['action'] == 'write':
                del pending[ino]
            continue
        del pending[ino]
        before, wanted, seen = prev['data']['seen_size'], prev['data']['size'], op['data']['seen_size']
        if wanted != before and seen == before:
            yield prev, op


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else 'logs/controller_debug.log'
    found = 0
    for trunc, nxt in find_lost_truncates(parse(path)):
        found += 1
        print(f"ino {trunc['data']['ino']}: truncate {trunc['data']['seen_size']} -> {trunc['data']['size']} "
              f"at {trunc['client_ts']} via {trunc['mount']} (pid {trunc['pid']}, {trunc['target']})")
        print(f"    next {nxt['action']} at {nxt['client_ts']} via {nxt['mount']} saw {nxt['data']['seen_size']} "
              f"({nxt['target']})")
    print(f"{found} suspected lost truncate(s)")
    return 1 if found else 0


if __name__ == '__main__':
    sys.exit(main())
