"""
Round-trip tests: server request builders -> real client operations on a temp directory -> server response handlers.
"""
import errno
import io
import itertools
import logging
import os
import posixpath
import random
import shutil
from stat import S_IMODE
import subprocess
import sys
import threading

import pytest

ROOT = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'client'))

import dynamo  # noqa: E402
import response_actions as client_actions  # noqa: E402
from config import error_codes  # noqa: E402
from locking import FLock  # noqa: E402
from server.async_controller import Controller, Job  # noqa: E402
from server import request_actions  # noqa: E402
from server.request_actions import request_action  # noqa: E402
from server.response_actions import involved, response_action  # noqa: E402
from tree import dirtree  # noqa: E402
from tree.dirtree import DirTree  # noqa: E402

logger = logging.getLogger('roundtrip')


class Harness:
    def __init__(self, mount_point):
        self.mount_point = mount_point
        self.dir_tree = DirTree()
        self.client = object.__new__(dynamo.Dynamo)
        self.client.logger = logging.getLogger('client')
        self.client.mount_points = [mount_point]
        self.client.flock = FLock('native')

    def dispatch(self, action, io_type='sequential'):
        data = request_action(action, logger, self.dir_tree, io_type=io_type)
        assert data is not None, f"no {action} request could be built"
        return {'action': action, 'data': data}

    def execute(self, work):
        return self.client._do_work(work)

    def complete(self, work, message):
        return response_action(logger, message, self.dir_tree, work['data'])

    def run(self, action, io_type='sequential'):
        work = self.dispatch(action, io_type)
        message = self.execute(work)
        return work, message, self.complete(work, message)

    def only_dir(self):
        [directory] = self.dir_tree.active
        return directory

    def path_of(self, target):
        return self.mount_point + target


@pytest.fixture(autouse=True)
def small_client_offsets(monkeypatch):
    random.seed(1234)
    monkeypatch.setattr(client_actions, 'OFFSETS_LIST', [0, 100, 4096])
    monkeypatch.setattr(client_actions, 'PADDING', [0])
    monkeypatch.setattr(client_actions, 'CHUNK_SIZES', client_actions.CHUNK_SIZES[:3])
    monkeypatch.setattr(dirtree, 'PRUNE_ON_PICK', 0)  # tests pick removed names on purpose


@pytest.fixture
def h(tmp_path):
    harness = Harness(str(tmp_path))
    _, msg, critical = harness.run('mkdir')
    assert msg['result'] == 'success' and not critical
    _, msg, critical = harness.run('touch')
    assert msg['result'] == 'success' and not critical
    return harness


def corrupt(h, work):
    data = work['data']
    with open(h.path_of(data['target']), 'r+b') as f:
        f.seek(data['offset'])
        f.write(b'X' * max(1, data['chunk_size']))


# --- protocol -----------------------------------------------------------------------------------------------------

def test_write_reports_bytes_written(h):
    work, msg, critical = h.run('write')
    assert msg['result'] == 'success' and not critical
    chunk = msg['data']['chunk_size']
    assert chunk in (4096, 8192, 16384)
    assert os.path.getsize(h.path_of(work['data']['target'])) >= msg['data']['offset'] + chunk


def test_synthetic_inodes_are_not_checked_when_check_ino_is_off(plain, monkeypatch):
    # SMB with noserverino: another mount invents a different inode number for the same file, and its link
    # count is stale when a hard link is made through a different mount; the size is still checked
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    plain.dir_tree.check_ino = False
    work = plain.dispatch('read')
    assert work['data']['expect_ino'] is not None
    msg = plain.execute(work)
    msg['data']['ino'] += 1
    msg['data']['nlink'] += 1
    assert plain.complete(work, msg) is False
    work = plain.dispatch('read')
    msg = plain.execute(work)
    msg['data']['seen_size'] += 1
    assert plain.complete(work, msg) is True


def test_a_listing_with_check_ino_off_judges_names_not_types(plain):
    # SMB readdir can swap the file/directory types of two entries; with check_ino off the listing is judged
    # by name only, but a name that is not listed at all is still detected
    plain.dir_tree.check_ino = False
    d = plain.only_dir()
    plain.run('mkdir')
    plain.dir_tree.active[:] = [d]  # keep listing the directory that holds the files, now with a subdirectory
    work = plain.dispatch('list')
    msg = plain.execute(work)
    msg['data']['dirs'].append(msg['data']['names'].pop(0))   # a file reported as a directory
    msg['data']['names'].append(msg['data']['dirs'].pop(0))   # the directory reported as a file
    assert plain.complete(work, msg) is False
    work = plain.dispatch('list')
    msg = plain.execute(work)
    msg['data']['names'].pop(0)
    assert plain.complete(work, msg) is True


def test_failure_message_uses_relative_target(h):
    work = h.dispatch('stat')
    os.remove(h.path_of(work['data']['target']))
    msg = h.execute(work)
    assert msg['result'] == 'failed'
    assert msg['target'] == work['data']['target']
    assert msg['mount_point'] == h.mount_point


def scrub_at_start(monkeypatch):
    draws = itertools.cycle([0.9, 0.0])  # anywhere in the file, at offset 0
    monkeypatch.setattr(client_actions.random, 'random', lambda: next(draws))


@pytest.mark.parametrize('planted', ['garbage', 'unissued write'])
def test_a_read_scrubs_data_outside_its_range(h, monkeypatch, planted):
    h.run('write', io_type='random')
    work = h.dispatch('read')
    assert work['data']['offset'] >= client_actions.SCRUB_LEN, "the read's own check must not see the planted data"
    with open(h.path_of(work['data']['target']), 'r+b') as f:
        f.write(b'x' * 64 if planted == 'garbage'
                else client_actions.stamped(h.dir_tree.run_id, h.dir_tree.last_write_id + 1, 0, client_actions.BLOCK))
    scrub_at_start(monkeypatch)
    msg = h.execute(work)
    monkeypatch.undo()
    assert msg['data']['scrub']['at'] == 0 and h.complete(work, msg) is True
    assert h.dir_tree.scrub_checks['regions'] == 1


def test_touch_creates_an_empty_file(tmp_path):
    """Lab soak (08:58): a write on a hot file ran between a touch's create and its one-byte write, which then
    overwrote the first byte of the write's data."""
    harness = Harness(str(tmp_path))
    harness.dir_tree.contended_op_ratio = 0
    harness.run('mkdir')
    work, msg, critical = harness.run('touch')
    assert msg['result'] == 'success' and not critical
    assert os.stat(harness.path_of(work['data']['target'])).st_size == 0
    assert harness.dispatch('read')['data']['expect_size'] == 0


def test_failure_message_names_the_call_that_failed(h):
    work = h.dispatch('read')
    os.remove(h.path_of(work['data']['target']))
    file, line = h.execute(work)['linenum'].split(':')
    with open(client_actions.__file__) as f:
        assert file == 'response_actions.py' and 'open(' in f.readlines()[int(line) - 1]


# --- data verification -------------------------------------------------------------------------------------------

def test_clean_read_after_write_is_verified(h):
    h.run('write')
    work, msg, critical = h.run('read')
    assert work['data']['verify_data'] is True
    assert work['data']['chunk_size'] > 0
    assert msg['result'] == 'success'
    assert not critical


def test_corruption_is_detected(h):
    h.run('write')
    work = h.dispatch('read')
    corrupt(h, work)
    assert h.complete(work, h.execute(work)) is True


def test_data_from_another_write_with_identical_size_is_detected(h):
    """With one fixed pattern for every write, a block left over from (or misdirected by) another write of the same
    size hashed the same and passed."""
    h.run('write')
    work = h.dispatch('read')
    data = work['data']
    other_write = data['write_id'] + 1000
    with open(h.path_of(data['target']), 'r+b') as f:
        f.seek(data['offset'])
        f.write(client_actions.stamped(data['run_id'], other_write, data['offset'], data['chunk_size']))
    msg = h.execute(work)
    assert msg['data']['bad_block'] == {'at': data['offset'], 'kind': 'stamp', 'run_id': data['run_id'],
                                        'write_id': other_write, 'offset': data['offset']}
    assert h.complete(work, msg) is True


def test_writes_are_stamped_with_their_write_id(h):
    work, msg, _ = h.run('write')
    with open(h.path_of(work['data']['target']), 'rb') as f:
        f.seek(msg['data']['offset'])
        block = f.read(client_actions.BLOCK)
    assert client_actions.describe_block(block, msg['data']['offset'])['write_id'] == work['data']['write_id']
    assert 'bad_block' not in h.run('read')[1]['data']


def test_read_overlapping_later_write_is_not_verified(h):
    h.run('write')
    read_work = h.dispatch('read')
    later = h.dispatch('write')['data']  # dispatched after the read, landed before it, result still out
    data = read_work['data']
    with open(h.path_of(data['target']), 'r+b') as f:
        f.seek(data['offset'])
        f.write(client_actions.stamped(data['run_id'], later['write_id'], data['offset'], data['chunk_size']))
    msg = h.execute(read_work)
    assert msg['data']['hash'] != data['hash'] and h.complete(read_work, msg) is False


def test_read_dispatched_during_inflight_write_is_not_verified(h):
    h.run('write')
    h.dispatch('write')
    read_work = h.dispatch('read')
    assert read_work['data']['verify_data'] is False


def test_overlapping_writes_disable_verification_until_next_clean_write(h):
    h.run('write')
    w1 = h.dispatch('write')
    w2 = h.dispatch('write')
    h.complete(w2, h.execute(w2))
    h.complete(w1, h.execute(w1))
    assert h.dispatch('read')['data']['verify_data'] is False
    h.run('write')
    assert h.dispatch('read')['data']['verify_data'] is True


def test_failed_write_disables_verification(h):
    h.run('write')
    work = h.dispatch('write')
    msg = h.execute(work)
    msg.update(result='failed', error_code=5, error_message='EIO')
    assert h.complete(work, msg) is True
    assert h.dispatch('read')['data']['verify_data'] is False


def test_truncate_into_written_range_keeps_reads_consistent(h, monkeypatch):
    h.run('write')
    monkeypatch.setattr(client_actions, 'OFFSETS_LIST', [0])
    _, msg, critical = h.run('truncate')
    assert msg['result'] == 'success' and not critical
    work, msg, critical = h.run('read')
    assert work['data']['verify_data'] is True
    assert not critical


def test_rename_keeps_integrity_tracking(h):
    h.run('write')
    _, msg, critical = h.run('rename')
    assert msg['result'] == 'success' and not critical
    work = h.dispatch('read')
    while name_of(work) != msg['data']['rename_dest']:
        work = h.dispatch('read')
    assert work['data']['verify_data'] is True
    assert work['data']['chunk_size'] > 0
    corrupt(h, work)
    assert h.complete(work, h.execute(work)) is True


def test_rename_racing_inflight_write_is_not_verified(h):
    h.run('write')
    write_work = h.dispatch('write')  # in flight while the rename is dispatched
    rename_work = h.dispatch('rename')
    rename_msg = h.execute(rename_work)  # rename hits the disk first...
    h.complete(write_work, h.execute(write_work))  # ...the write recreates the old name, but reports back first
    assert h.complete(rename_work, rename_msg) is False
    new_name = rename_msg['data']['rename_dest']
    new_file = h.only_dir().get_file_by_name(new_name)
    assert new_file.verifiable is False


def test_write_in_flight_on_an_old_name_keeps_the_moved_inode_unverifiable(h, monkeypatch):
    """Seen in the lab: a truncate of a hot file finished 88 s after dispatch, once the file had been renamed and moved
    over another name. A clean write to that name in between had made it verifiable, so the shrunk file was critical."""
    h.run('write')
    truncate = h.dispatch('truncate')  # opened the inode; lands whenever it finishes
    _, msg, _ = h.run('rename')
    moved = msg['data']['rename_dest']
    over = name_of(h.run('touch')[0])
    rename_over = dispatch_rename_over(h, monkeypatch, moved, over)
    assert h.complete(rename_over, h.execute(rename_over)) is False
    monkeypatch.setattr(h.only_dir(), 'get_random_file', lambda: h.only_dir().get_file_by_name(over))
    h.run('write')
    assert h.dispatch('read')['data']['verify_data'] is False
    h.complete(truncate, h.execute(truncate))
    h.run('write')
    assert h.dispatch('read')['data']['verify_data'] is True


def test_truncate_does_not_make_unknown_data_verifiable(h, monkeypatch):
    """Seen in the lab: a file renamed while a write was in flight was truncated beyond the recorded range, and
    the next read was verified against data that was never confirmed."""
    h.run('write')
    write_work = h.dispatch('write')
    rename_work = h.dispatch('rename')  # source not quiet: the renamed content is unknown
    rename_msg = h.execute(rename_work)
    h.complete(rename_work, rename_msg)
    h.complete(write_work, h.execute(write_work))
    new_name = rename_msg['data']['rename_dest']
    monkeypatch.setattr(client_actions, 'OFFSETS_LIST', [1 << 20])  # past the recorded range
    truncate = dispatch_for(h, 'truncate', new_name)
    assert h.complete(truncate, h.execute(truncate)) is False
    assert dispatch_for(h, 'read', new_name)['data']['verify_data'] is False


def test_truncate_keeps_verified_range_verifiable(h, monkeypatch):
    h.run('write')
    monkeypatch.setattr(client_actions, 'OFFSETS_LIST', [1 << 20])
    h.run('truncate')
    work, msg, critical = h.run('read')
    assert work['data']['verify_data'] is True and work['data']['chunk_size'] > 0
    assert not critical


def test_results_report_inode_and_size_seen(h):
    work, msg, _ = h.run('write')
    st = os.stat(h.path_of(work['data']['target']))
    assert msg['data']['ino'] == st.st_ino
    _, msg, _ = h.run('read')
    assert msg['data']['ino'] == st.st_ino and msg['data']['seen_size'] == st.st_size


def test_lock_contention_is_reported_and_benign(h):
    h.run('write')
    work = h.dispatch('read')
    holder = subprocess.Popen(
        [sys.executable, '-c',
         'import fcntl, sys\n'
         'f = open(sys.argv[1], "r+b")\n'
         'fcntl.lockf(f.fileno(), fcntl.LOCK_EX, 0, 0, 0)\n'
         'print("locked", flush=True)\n'
         'sys.stdin.read()\n',
         h.path_of(work['data']['target'])],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert holder.stdout.readline().strip() == 'locked'
        msg = h.execute(work)
    finally:
        holder.communicate('')
    assert msg['result'] == 'failed'
    assert msg['error_code'] == error_codes.LOCK_CONTENTION
    assert h.complete(work, msg) is False


# --- namespace verification --------------------------------------------------------------------------------------

def test_unexpected_enoent_is_detected(h):
    work = h.dispatch('stat')
    os.remove(h.path_of(work['data']['target']))
    assert h.complete(work, h.execute(work)) is True


def test_enoent_on_delete_itself_is_detected(h):
    work = h.dispatch('delete')
    os.remove(h.path_of(work['data']['target']))
    assert h.complete(work, h.execute(work)) is True


def test_enoent_after_dispatched_delete_is_benign(h):
    stat_work = h.dispatch('stat')
    _, msg, critical = h.run('delete')
    assert msg['result'] == 'success' and not critical
    msg = h.execute(stat_work)
    assert msg['result'] == 'failed'
    assert h.complete(stat_work, msg) is False


def test_enoent_racing_a_rename_over_the_name_is_benign(h):
    work = h.dispatch('stat')
    [f] = [f for f in h.only_dir()._files if work['data']['target'].endswith('/' + f.name)]
    request_actions._record_handles({}, f, replaces=True)  # what a rename_exist onto it records
    os.remove(h.path_of(work['data']['target']))  # the moment the client has silly-renamed the target
    assert h.complete(work, h.execute(work)) is False


def test_request_after_dispatched_delete_does_not_expect_file(h):
    h.dispatch('delete')
    assert h.dispatch('stat')['data']['verify_exists'] is False


def test_enoent_on_synced_directory_is_detected(h):
    work = h.dispatch('list')
    d = h.only_dir().path
    for name in os.listdir(h.path_of(d)):
        os.remove(h.path_of(d + '/' + name))
    os.rmdir(h.path_of(d))
    assert h.complete(work, h.execute(work)) is True


@pytest.fixture
def plain(tmp_path):
    """One directory with three exclusive (not hot) files, one of them written: listings judge all of them."""
    harness = Harness(str(tmp_path))
    harness.dir_tree.contended_op_ratio = 0
    harness.run('mkdir')
    for _ in range(3):
        harness.run('touch')
    harness.run('write')
    return harness


def dispatch_held(harness, action):
    """Dispatch and hold the job's files busy, as the controller does."""
    work = harness.dispatch(action)
    held = involved(harness.dir_tree, work['data'])
    harness.dir_tree.hold(held)
    return work, held


def complete_held(harness, work, held, msg):
    critical = harness.complete(work, msg)
    harness.dir_tree.release(held)
    return critical


def test_listing_matches_the_tracked_names(plain):
    plain.run('delete')
    plain.run('rename')
    _, msg, critical = plain.run('list')
    assert msg['result'] == 'success' and not critical
    assert plain.dir_tree.listed_names_checked == len(plain.only_dir()._files) >= 3


def test_file_missing_from_listing_is_detected(plain):
    work = plain.dispatch('list')
    os.remove(plain.path_of(f"{work['data']['target']}/{file_names(plain)[0]}"))
    assert plain.complete(work, plain.execute(work)) is True


def test_unknown_file_in_listing_is_detected(plain):
    d = plain.path_of(plain.only_dir().path)
    open(d + '/.nfs000000001', 'w').close()  # NFS silly rename of an open, deleted file
    assert plain.run('list')[2] is False
    open(d + '/stray', 'w').close()
    assert plain.run('list')[2] is True


@pytest.mark.parametrize('remove', ['delete', 'rename'])
@pytest.mark.parametrize('listed_first', [True, False])
def test_listing_racing_a_removal_is_not_judged(plain, remove, listed_first):
    listing = plain.dispatch('list')
    work, held = dispatch_held(plain, remove)
    if listed_first:
        list_msg = plain.execute(listing)
        complete_held(plain, work, held, plain.execute(work))
    else:  # the removal ran first and its result is still out
        remove_msg = plain.execute(work)
        list_msg = plain.execute(listing)
    assert plain.complete(listing, list_msg) is False
    if not listed_first:
        complete_held(plain, work, held, remove_msg)


def pin(harness, monkeypatch, name):
    d = harness.only_dir()
    monkeypatch.setattr(d, 'get_random_file', lambda: d.get_file_by_name(name))
    monkeypatch.setattr(request_actions, 'LINK_OP_RATIO', 0)


def test_replaced_inode_is_detected(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    work, _, critical = plain.run('read')
    assert not critical and work['data']['expect_ino'] is not None
    path = plain.path_of(work['data']['target'])
    shutil.copy(path, path + '.new')
    os.replace(path + '.new', path)  # same name and data, another inode
    assert plain.run('stat')[2] is True
    assert plain.run('stat')[2] is False, "the inode seen is adopted, so it is reported once"


def test_size_change_is_detected_by_operations_that_open_the_file(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    work, msg, _ = plain.run('read')
    os.truncate(plain.path_of(work['data']['target']), msg['data']['seen_size'] + 1)
    assert plain.run('stat')[2] is False  # a bare stat may see cached attributes, so it checks the inode only
    assert plain.run('read')[2] is True


def test_inode_follows_renames(plain, monkeypatch):
    src, dst = file_names(plain)[:2]
    pin(plain, monkeypatch, src)
    ino = plain.run('stat')[1]['data']['ino']
    moved = plain.run('rename')[1]['data']['rename_dest']
    pin(plain, monkeypatch, moved)
    stat = plain.dispatch('stat')
    assert stat['data']['expect_ino'] == ino and plain.complete(stat, plain.execute(stat)) is False
    work = dispatch_rename_over(plain, monkeypatch, moved, dst)
    assert plain.complete(work, plain.execute(work)) is False
    pin(plain, monkeypatch, dst)
    stat = plain.dispatch('stat')
    assert stat['data']['expect_ino'] == ino and plain.complete(stat, plain.execute(stat)) is False


def test_failed_write_leaves_the_size_unknown_until_seen_again(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    work = plain.dispatch('write')
    msg = plain.execute(work)
    msg.update(result='failed', error_code=errno.EIO, error_message='EIO')
    assert plain.complete(work, msg) is True
    read = plain.dispatch('read')
    assert read['data']['expect_size'] is None
    plain.complete(read, plain.execute(read))
    assert plain.dispatch('read')['data']['expect_size'] is not None


def test_truncate_leaves_the_size_unknown_while_one_on_an_old_name_may_land(plain, monkeypatch):
    """Seen in the lab (16:12): a truncate sent just before a rename finished 3 s after a truncate on the new name,
    which had marked the size as known, so the next read was checked against the wrong size."""
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    late = plain.dispatch('truncate')
    late_msg = plain.execute(late)  # opened the inode before the rename
    moved = plain.run('rename')[1]['data']['rename_dest']
    pin(plain, monkeypatch, moved)
    plain.run('truncate')
    plain.complete(late, late_msg)
    assert plain.dispatch('read')['data']['expect_size'] is None


def test_overlapping_truncates_leave_the_size_unknown(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    _, msg, _ = plain.run('truncate')
    assert plain.dispatch('read')['data']['expect_size'] == msg['data']['size'], "a lone truncate sets the size"
    first, second = plain.dispatch('truncate'), plain.dispatch('truncate')
    plain.complete(first, plain.execute(first))
    plain.complete(second, plain.execute(second))
    assert plain.dispatch('read')['data']['expect_size'] is None


def test_files_of_a_retired_directory_are_re_read(plain, monkeypatch):
    monkeypatch.setattr(request_actions, 'OLD_DATA_READ_RATIO', 1)
    d = plain.only_dir()
    plain.dir_tree.retire(d)
    assert len(plain.dir_tree.archive) == 1, "only the written file has known content"
    d.locked = True
    assert request_actions.read_request(logger, plain.dir_tree) is None, "nothing starts under a draining rename"
    d.locked = False
    work = plain.dispatch('read')
    assert involved(plain.dir_tree, work['data']) == d.chain(), "renames of its ancestors must wait for the read"
    msg = plain.execute(work)
    critical = plain.complete(work, msg)
    assert work['data']['old_data'] and msg['result'] == 'success' and not critical
    assert plain.dir_tree.old_data_checked == 1
    work = plain.dispatch('read')
    corrupt(plain, work)
    assert plain.complete(work, plain.execute(work)) is True
    work = plain.dispatch('read')
    os.remove(plain.path_of(work['data']['target']))
    assert plain.complete(work, plain.execute(work)) is True, "a lost old file is critical"


@pytest.mark.parametrize('action', ['delete', 'rename', 'rename_exist'])
def test_a_failed_removal_leaves_the_size_of_the_name_unknown(plain, monkeypatch, action):
    """Lab: a rename_exist got ETXTBSY (its destination was hot), and the next write on its source saw the
    source's real size while the controller expected the empty file a removal leaves."""
    d = plain.only_dir()
    [written] = [f for f in d._files if f.data_pattern_len]
    other = next(f for f in d._files if f is not written)
    picks = itertools.chain([written, other] if action == 'rename_exist' else [], itertools.repeat(written))
    monkeypatch.setattr(d, 'get_random_file', lambda: next(picks))
    work = plain.dispatch(action)
    failed = {'result': 'failed', 'action': action, 'target': work['data']['target'], 'error_code': errno.EEXIST,
              'error_message': 'File exists', 'mount_point': plain.mount_point, 'data': {}}
    assert plain.complete(work, failed) is False
    write = plain.dispatch('write')
    assert write['data']['exclusive'] and write['data']['expect_size'] is None
    assert plain.complete(write, plain.execute(write)) is False


def test_a_file_with_a_job_in_flight_is_not_archived(plain):
    [written] = [f for f in plain.only_dir()._files if f.data_pattern_len]
    plain.dir_tree.hold([written])
    plain.dir_tree.retire(plain.only_dir())
    assert plain.dir_tree.archive == [], "its in-flight write could still change the data"


def mkdir_under(harness, monkeypatch, parent):
    choice = random.choice
    with monkeypatch.context() as m:
        m.setattr(random, 'choice', lambda seq: parent if isinstance(seq, list) and parent in seq else choice(seq))
        return harness.dispatch('mkdir')


@pytest.fixture
def nested(plain, monkeypatch):
    """plain's directory with one empty subdirectory; requests target the directory in nested.pick['dir']."""
    plain.parent = plain.only_dir()
    work = mkdir_under(plain, monkeypatch, plain.parent)
    assert plain.complete(work, plain.execute(work)) is False
    [plain.child] = plain.parent.children.values()
    plain.pick = {'dir': plain.parent}
    monkeypatch.setattr(plain.dir_tree, 'get_random_dir', lambda: plain.pick['dir'])
    return plain


def test_subdirectories_are_compared(nested):
    assert nested.run('list')[2] is False
    os.mkdir(nested.path_of(nested.parent.path + '/stray'))
    assert nested.run('list')[2] is True
    os.rmdir(nested.path_of(nested.parent.path + '/stray'))
    os.rmdir(nested.path_of(nested.child.path))
    assert nested.run('list')[2] is True


def test_a_subdirectory_renamed_while_a_listing_ran_is_not_an_unexpected_name(nested):
    """Seen in the lab: the scan straddled a rename_dir, so the old directory name came back as a name, not a
    directory. A listing dispatched before the rename is not judged on untracked names either."""
    work = nested.dispatch('list')
    msg = nested.execute(work)
    msg['data']['names'].append(nested.child.name)
    nested.parent.child_ops_done = work['data']['seq'] + 1  # a child op finished after the listing was dispatched
    assert nested.complete(work, msg) is False
    nested.parent.child_ops_done = 0
    work = nested.dispatch('list')
    msg = nested.execute(work)
    msg['data']['names'].append('strayname')
    assert nested.complete(work, msg) is True  # an untracked name is still unexpected when nothing raced the listing


def test_expected_state_follows_directory_renames_and_skips_locked_directories(nested):
    nested.run('rename_dir')
    [entry] = nested.dir_tree.expected_state()
    assert entry['target'].startswith(nested.parent.path + '/') and os.path.exists(nested.path_of(entry['target']))
    nested.parent.locked = True
    assert list(nested.dir_tree.expected_state()) == []


@pytest.mark.parametrize('action', ['mkdir', 'rename_dir', 'rmdir'])
@pytest.mark.parametrize('listed_first', [True, False])
def test_listing_racing_a_subdirectory_change_is_not_judged(nested, monkeypatch, action, listed_first):
    listing = nested.dispatch('list')
    if action == 'mkdir':
        work = mkdir_under(nested, monkeypatch, nested.parent)
        held = involved(nested.dir_tree, work['data'])
        nested.dir_tree.hold(held)
    else:
        nested.pick['dir'] = nested.child
        work, held = dispatch_held(nested, action)
    if listed_first:
        list_msg = nested.execute(listing)
        assert complete_held(nested, work, held, nested.execute(work)) is False
    else:  # the change ran first and its result is still out
        change_msg = nested.execute(work)
        list_msg = nested.execute(listing)
    assert nested.complete(listing, list_msg) is False
    if not listed_first:
        assert complete_held(nested, work, held, change_msg) is False


def test_name_removed_during_a_listing_is_not_pruned_before_its_result(plain, monkeypatch):
    listing = plain.dispatch('list')
    work, held = dispatch_held(plain, 'delete')
    list_msg = plain.execute(listing)
    complete_held(plain, work, held, plain.execute(work))
    monkeypatch.setattr(dirtree, 'PRUNE_ON_PICK', 1)
    for _ in range(50):
        plain.only_dir().get_random_file()
    assert plain.complete(listing, list_msg) is False


def test_failed_write_on_a_removed_name_leaves_its_existence_unknown(plain):
    _, msg, _ = plain.run('delete')
    removed = posixpath.basename(msg['target'])
    plain.only_dir().get_random_file = lambda: plain.only_dir().get_file_by_name(removed)
    work = plain.dispatch('write')
    msg = plain.execute(work)  # recreated the name
    msg.update(result='failed', error_code=errno.EIO, error_message='EIO')
    assert plain.complete(work, msg) is True
    del plain.only_dir().get_random_file
    assert plain.run('list')[2] is False


def dispatch_for(harness, action, file_name):
    """Dispatch `action` until it targets file_name (requests pick a random file)."""
    for _ in range(200):
        work = harness.dispatch(action)
        if work['data']['target'].split('/')[2] == file_name:
            return work
    raise AssertionError(f"no {action} request targeted {file_name}")


@pytest.mark.parametrize('remove', ['delete', 'rename'])
def test_late_touch_recreating_removed_name_is_not_checked_against_old_data(tmp_path, remove):
    """Seen in the lab: a touch queued behind slow jobs ran after the name was written and renamed away, creating an
    empty file. Reads of the name were then verified against the data that had moved."""
    harness = Harness(str(tmp_path))
    harness.run('mkdir')
    late_touch = harness.dispatch('touch')
    name = late_touch['data']['target'].split('/')[2]
    _, msg, _ = harness.run('write')
    assert msg['result'] == 'success'
    _, msg, critical = harness.run(remove)
    assert msg['result'] == 'success' and not critical
    msg = harness.execute(late_touch)
    assert msg['result'] == 'success'  # the old name exists again, empty
    assert harness.complete(late_touch, msg) is False

    read = dispatch_for(harness, 'read', name)
    assert read['data']['verify_data'] is False
    assert harness.complete(read, harness.execute(read)) is False

    write = dispatch_for(harness, 'write', name)
    harness.complete(write, harness.execute(write))
    read = dispatch_for(harness, 'read', name)
    assert read['data']['verify_data'] is True, "a clean write in the new incarnation is verifiable again"
    assert harness.complete(read, harness.execute(read)) is False


def test_touch_result_processed_after_delete_does_not_mark_file_on_disk(tmp_path):
    harness = Harness(str(tmp_path))
    harness.run('mkdir')
    touch = harness.dispatch('touch')
    touch_msg = harness.execute(touch)
    delete = harness.dispatch('delete')
    delete_msg = harness.execute(delete)
    assert delete_msg['result'] == 'success'
    harness.complete(delete, delete_msg)
    harness.complete(touch, touch_msg)  # the touch ran first on disk, but its result arrives last
    stat = harness.dispatch('stat')
    assert stat['data']['verify_exists'] is False
    assert harness.complete(stat, harness.execute(stat)) is False


def test_write_result_processed_after_delete_does_not_mark_file_on_disk(h):
    write = h.dispatch('write')
    write_msg = h.execute(write)
    delete = h.dispatch('delete')
    h.complete(delete, h.execute(delete))
    assert h.complete(write, write_msg) is False  # the write ran first on disk, but its result arrives last
    stat = h.dispatch('stat')
    assert stat['data']['verify_exists'] is False
    assert h.complete(stat, h.execute(stat)) is False


def estale(msg):
    msg.update(result='failed', error_code=errno.ESTALE, error_message='Stale file handle')
    return msg


def test_touch_estale_racing_delete_is_benign(tmp_path):
    harness = Harness(str(tmp_path))
    harness.run('mkdir')
    touch = harness.dispatch('touch')
    touch_msg = harness.execute(touch)
    delete = harness.dispatch('delete')  # removes the file between touch's create and its write
    harness.complete(delete, harness.execute(delete))
    assert harness.complete(touch, estale(touch_msg)) is False


def test_touch_estale_without_removal_is_critical(tmp_path):
    harness = Harness(str(tmp_path))
    harness.run('mkdir')
    touch = harness.dispatch('touch')
    assert harness.complete(touch, estale(harness.execute(touch))) is True


def test_read_eio_racing_rename_is_benign(tmp_path):
    """Lab NFSv4.2 soak: a read whose file was renamed while it ran came back EIO, not ESTALE."""
    harness = Harness(str(tmp_path))
    harness.run('mkdir')
    harness.run('touch')
    read = harness.dispatch('read')
    read_msg = harness.execute(read)
    rename = harness.dispatch('rename')
    harness.complete(rename, harness.execute(rename))
    read_msg.update(result='failed', error_code=errno.EIO, error_message='Input/output error')
    assert harness.complete(read, read_msg) is False
    assert harness.dir_tree.tolerated == {'EIO with a delete/rename racing': 1}


def test_read_eio_on_a_contended_file_is_benign_but_on_an_exclusive_one_is_critical(plain, monkeypatch):
    """Lab NFSv4.2 soak: a read overlapping a concurrent write on a hot file came back EIO with no
    delete/rename anywhere near it."""
    name = file_names(plain)[0]
    pin(plain, monkeypatch, name)
    plain.run('write')  # learns inode, so the next read is exclusive
    work = plain.dispatch('read')
    assert work['data']['exclusive'] is True
    msg = plain.execute(work)
    msg.update(result='failed', error_code=errno.EIO, error_message='Input/output error')
    assert plain.complete(work, msg) is True
    plain.only_dir().get_file_by_name(name).contended = True
    work = plain.dispatch('read')
    assert work['data']['exclusive'] is False
    msg = plain.execute(work)
    msg.update(result='failed', error_code=errno.EIO, error_message='Input/output error')
    assert plain.complete(work, msg) is False
    assert plain.dir_tree.tolerated == {'EIO on a contended read': 1}


# --- NFS lookup cache ---------------------------------------------------------------------------------------------

@pytest.fixture
def cached(tmp_path, monkeypatch):
    """plain, through mounts that may resolve a name as it was up to 60 s before (on a fake clock)."""
    now = [1000.0]
    monkeypatch.setattr(dirtree, 'clock', lambda: now[0])
    harness = Harness(str(tmp_path))
    harness.dir_tree.contended_op_ratio = 0
    harness.dir_tree.name_cache_s = 60
    harness.run('mkdir')
    for _ in range(3):
        harness.run('touch')
    harness.wait = lambda: now.__setitem__(0, now[0] + 61)
    harness.wait()  # the created names are settled
    harness.run('write')
    return harness


def test_a_recently_changed_name_is_not_checked_until_the_cache_expires(cached, monkeypatch):
    pin(cached, monkeypatch, file_names(cached)[0])
    cached.run('delete')
    cached.run('write')  # recreates the name, unless a stale entry sent it to the old inode
    stat = cached.dispatch('stat')
    assert not stat['data']['verify_exists'] and not stat['data']['exclusive']
    os.remove(cached.path_of(stat['data']['target']))
    assert cached.complete(stat, cached.execute(stat)) is False
    stat = cached.dispatch('stat')
    assert cached.complete(stat, estale(cached.execute(stat))) is False
    open(cached.path_of(stat['data']['target']), 'w').close()
    cached.wait()
    assert cached.run('list')[2] is False, "the write may have created the name or not"
    cached.run('write')
    assert cached.dispatch('stat')['data']['verify_exists'] is False, "mounts may still cache the name as missing"
    cached.wait()
    stat = cached.dispatch('stat')
    assert stat['data']['verify_exists'] and stat['data']['exclusive']
    os.remove(cached.path_of(stat['data']['target']))
    assert cached.complete(stat, cached.execute(stat)) is True


def test_subdirectories_are_not_judged_within_the_cache_window_of_a_change(cached, monkeypatch):
    pin(cached, monkeypatch, name_of(cached.run('touch')[0]))
    cached.run('rename_dir')
    assert cached.dispatch('stat')['data']['verify_exists'] is True, "new names, and names beneath a renamed directory"
    d = cached.only_dir()
    cached.dir_tree.get_random_dir = lambda: d
    mkdir = mkdir_under(cached, monkeypatch, d)
    assert cached.complete(mkdir, cached.execute(mkdir)) is False
    os.mkdir(cached.path_of(d.path) + '/stray')
    assert cached.run('list')[2] is False
    cached.wait()
    assert cached.run('list')[2] is True


def test_a_write_through_a_stale_name_may_land_on_the_file_it_was_renamed_to(cached, monkeypatch):
    [written] = [f.name for f in cached.only_dir()._files if f.data_pattern_len]
    pin(cached, monkeypatch, written)
    moved = cached.run('rename')[1]['data']['rename_dest']
    cached.run('write')
    pin(cached, monkeypatch, moved)
    assert cached.dispatch('read')['data']['verify_data'] is False
    cached.wait()
    cached.run('write')
    assert cached.dispatch('read')['data']['verify_data'] is True
    pin(cached, monkeypatch, written)
    assert cached.dispatch('read')['data']['verify_data'] is False, "the write may have missed the name it was sent to"


def test_a_listing_does_not_judge_names_changed_within_the_cache_window(cached, monkeypatch):
    _, msg, _ = cached.run('delete')
    open(cached.path_of(msg['target']), 'w').close()  # what a stale listing may still show
    monkeypatch.setattr(dirtree, 'PRUNE_ON_PICK', 1)
    for _ in range(50):
        cached.only_dir().get_random_file()
    assert cached.run('list')[2] is False
    cached.wait()
    assert cached.run('list')[2] is True


def test_a_file_whose_name_changed_within_the_cache_window_is_not_archived(cached):
    [written] = [f for f in cached.only_dir()._files if f.data_pattern_len]
    written.begin_replace()  # as a rename over it does, finishing a cache window later
    cached.wait()
    written.end_replace()
    assert list(cached.dir_tree.expected_state()) == []
    cached.dir_tree.retire(cached.only_dir())
    assert cached.dir_tree.archive == []


def unlock_failed(msg):
    msg.update(result='failed', error_code=error_codes.UNLOCK_FAILED, error_message='Unlock was not granted')
    return msg


def dispatch_rename_over(harness, monkeypatch, src_name, dst_name):
    directory = harness.only_dir()
    picks = iter([directory.get_file_by_name(src_name), directory.get_file_by_name(dst_name)])
    with monkeypatch.context() as m:
        m.setattr(directory, 'get_random_file', lambda: next(picks))
        return harness.dispatch('rename_exist')


def name_of(work):
    return posixpath.basename(work['data']['target'])


def file_names(harness):
    return [f.name for f in harness.only_dir().files_dict.values()]


@pytest.mark.parametrize('action', ['write', 'truncate'])
def test_eagain_on_a_blocking_mutation_is_critical(h, action):
    """Lock contention has its own code; write(2) and ftruncate(2) on a blocking descriptor never return EAGAIN."""
    work = h.dispatch(action)
    msg = h.execute(work)
    msg.update(result='failed', error_code=errno.EAGAIN, error_message='Resource temporarily unavailable')
    assert h.complete(work, msg) is True


def test_enolck_on_unlock_is_reported_as_unlock_failure(h, monkeypatch):
    h.run('write')

    def lockf(fd, cmd, *args):
        if cmd == client_actions.fcntl.LOCK_UN:
            raise OSError(errno.ENOLCK, 'No locks available')
        return client_actions.fcntl.lockf(fd, cmd, *args)

    monkeypatch.setattr(h.client.flock, 'lockf', lockf)
    for action in ('read', 'write'):
        msg = h.execute(h.dispatch(action))
        assert msg['result'] == 'failed' and msg['error_code'] == error_codes.UNLOCK_FAILED


def test_eio_on_lock_is_reported_as_stale_handle(h, monkeypatch):
    """NFSv4.1 accounts a lock whose stateid a racing delete invalidated as EIO during lock-state recovery, where
    NFSv3/NLM answers ESTALE (seen in the NFSv4.1 lab runs, M8.3)."""
    h.run('touch')

    def lockf(fd, cmd, *args):
        if cmd != client_actions.fcntl.LOCK_UN:
            raise OSError(errno.EIO, 'Input/output error')
        return client_actions.fcntl.lockf(fd, cmd, *args)

    monkeypatch.setattr(h.client.flock, 'lockf', lockf)
    for action in ('read', 'write'):
        msg = h.execute(h.dispatch(action))
        assert msg['result'] == 'failed' and msg['error_code'] == errno.ESTALE


def test_eio_on_lock_racing_a_delete_is_benign(h, monkeypatch):
    h.run('touch')
    h.run('write')
    read = h.dispatch('read')
    pin(h, monkeypatch, name_of(read))
    assert h.run('delete')[2] is False
    open(h.path_of(read['data']['target']), 'w').close()  # recreated under the same name, as a hot file is

    def lockf(fd, cmd, *args):
        if cmd != client_actions.fcntl.LOCK_UN:
            raise OSError(errno.EIO, 'Input/output error')
        return client_actions.fcntl.lockf(fd, cmd, *args)

    monkeypatch.setattr(h.client.flock, 'lockf', lockf)
    msg = h.execute(read)
    assert msg['result'] == 'failed' and msg['error_code'] == errno.ESTALE
    assert h.complete(read, msg) is False


def test_a_failed_rename_over_leaves_a_hot_destination_of_unknown_existence(plain, monkeypatch):
    """Lab NFSv4.2 soak: Linux silly-renamed the (open) destination away, the rename then failed, and the
    next delete of the name got ENOENT although the model expected it on disk."""
    src, dst = file_names(plain)[:2]
    plain.only_dir().get_file_by_name(dst).contended = True
    work = dispatch_rename_over(plain, monkeypatch, src, dst)
    assert work['data']['dst_exclusive'] is False
    msg = plain.execute(work)
    dst_path = plain.path_of(work['data']['rename_dest'])
    os.rename(dst_path, dst_path + '.silly')  # as a silly rename leaves the name: gone, the inode held open
    pin(plain, monkeypatch, src)
    src_delete = plain.dispatch('delete')  # moves the source's generation, so its ENOENT below is not judged
    msg.update(result='failed', error_code=errno.ENOENT, error_message='No such file or directory')
    assert plain.complete(work, msg) is False
    assert plain.complete(src_delete, plain.execute(src_delete)) is False
    pin(plain, monkeypatch, dst)
    work, msg, critical = plain.run('delete')
    assert msg['result'] == 'failed' and msg['error_code'] == errno.ENOENT and not critical
    assert plain.dir_tree.tolerated == {'ENOENT after a failed rename over the name': 1}


def test_written_data_reaches_the_file_before_the_unlock(h, monkeypatch):
    """NFS mounts report st_blksize up to 1 MB, which Python uses as the buffer size."""
    fdopen, at_unlock = os.fdopen, []

    def lockf(fd, cmd, length, start, whence):
        if cmd == client_actions.fcntl.LOCK_UN:
            at_unlock.append(os.pread(fd, length, start))
        return client_actions.fcntl.lockf(fd, cmd, length, start, whence)

    monkeypatch.setattr(client_actions.os, 'fdopen', lambda fd, mode: fdopen(fd, mode, buffering=1024 * 1024))
    monkeypatch.setattr(client_actions, 'CHUNK_SIZES', [4096])
    monkeypatch.setattr(h.client.flock, 'lockf', lockf)
    msg = h.execute(h.dispatch('write'))
    assert [client_actions.xxhash.xxh64(data).intdigest() for data in at_unlock] == [msg['data']['hash']]


def test_unlock_failure_on_read_racing_rename_over_is_benign(h, monkeypatch):
    """Seen in the lab: a rename onto the file being read made the server answer the read's unlock with
    NLM4_STALE_FH, which Linux reports as ENOLCK."""
    h.run('touch')
    h.run('write')
    read = h.dispatch('read')
    target = name_of(read)
    other = next(n for n in file_names(h) if n != target)
    rename_over = dispatch_rename_over(h, monkeypatch, other, target)
    read_msg = h.execute(read)
    assert h.complete(rename_over, h.execute(rename_over)) is False
    assert h.complete(read, unlock_failed(read_msg)) is False


@pytest.mark.parametrize('verifiable', [True, False])
def test_a_failed_rename_over_leaves_an_exclusive_destination_as_it_was(plain, monkeypatch, verifiable):
    [written] = [f for f in plain.only_dir()._files if f.data_pattern_len]
    removed = next(n for n in file_names(plain) if n != written.name)
    pin(plain, monkeypatch, removed)
    plain.run('delete')
    written.verifiable = verifiable
    rename_over = dispatch_rename_over(plain, monkeypatch, removed, written.name)
    msg = plain.execute(rename_over)
    assert msg['error_code'] == errno.ENOENT and plain.complete(rename_over, msg) is False
    pin(plain, monkeypatch, written.name)
    read = plain.dispatch('read')
    assert read['data']['verify_data'] is verifiable and read['data']['expect_size'] is not None
    assert plain.complete(read, plain.execute(read)) is False


@pytest.mark.parametrize('hot', [True, False])
def test_etxtbsy_on_rename_over_is_expected_only_on_a_hot_destination(plain, monkeypatch, hot):
    src, dst = file_names(plain)[:2]
    plain.only_dir().get_file_by_name(dst).contended = hot
    rename_over = dispatch_rename_over(plain, monkeypatch, src, dst)

    def busy(*args):
        raise OSError(errno.ETXTBSY, os.strerror(errno.ETXTBSY))
    with monkeypatch.context() as m:
        m.setattr(os, 'rename', busy)
        msg = plain.execute(rename_over)
    assert msg['error_code'] == errno.ETXTBSY
    assert os.path.exists(plain.path_of(rename_over['data']['rename_source'])), "a failed rename must not copy"
    assert plain.complete(rename_over, msg) is (not hot)


@pytest.mark.parametrize('action', ['stat', 'read', 'write', 'truncate', 'delete'])
def test_stale_handle_racing_delete_is_benign(h, action):
    h.run('write')
    work = h.dispatch(action)
    msg = h.execute(work)
    delete = dispatch_for(h, 'delete', name_of(work))
    h.complete(delete, h.execute(delete))
    assert h.complete(work, estale(msg)) is False


@pytest.mark.parametrize('action', ['stat', 'read', 'write', 'truncate', 'delete', 'rename'])
@pytest.mark.parametrize('fail', [estale, unlock_failed])
def test_stale_handle_without_race_is_critical(h, action, fail):
    h.run('write')
    work = h.dispatch(action)
    assert h.complete(work, fail(h.execute(work))) is True


def test_stale_handle_after_completed_rename_over_is_critical(h, monkeypatch):
    h.run('touch')
    h.run('write')
    names = file_names(h)
    rename_over = dispatch_rename_over(h, monkeypatch, names[0], names[1])
    h.complete(rename_over, h.execute(rename_over))
    read = dispatch_for(h, 'read', names[1])
    assert read['data']['handles_quiet'] is True
    assert h.complete(read, unlock_failed(h.execute(read))) is True


def test_missing_file_is_detected_again_after_recreation(h):
    _, msg, critical = h.run('delete')
    assert msg['result'] == 'success' and not critical
    _, msg, _ = h.run('write')  # recreates the name in a new incarnation
    assert msg['result'] == 'success'
    stat = h.dispatch('stat')
    assert stat['data']['verify_exists'] is True
    os.remove(h.path_of(stat['data']['target']))
    assert h.complete(stat, h.execute(stat)) is True


def test_write_creating_a_file_never_truncates_existing_data(h, monkeypatch):
    first, msg, _ = h.run('write')
    path = h.path_of(first['data']['target'])
    offset, chunk, expected_hash = msg['data']['offset'], msg['data']['chunk_size'], msg['data']['hash']
    # Another writer creates the file between an existence check and the open
    monkeypatch.setattr(client_actions.os.path, 'exists', lambda p: False)
    h.run('write')
    monkeypatch.undo()
    with open(path, 'rb') as f:
        f.seek(offset)
        assert client_actions.xxhash.xxh64(f.read(chunk)).intdigest() == expected_hash


def test_rename_exist_destination_comes_from_destination_dir(tmp_path):
    harness = Harness(str(tmp_path))
    for _ in range(3):
        harness.run('mkdir')
    for _ in range(12):
        harness.run('touch')
    for _ in range(50):
        data = request_action('rename_exist', logger, harness.dir_tree, io_type='sequential')
        if data is None:
            continue
        dst_dir, dst_name = posixpath.split(data['rename_dest'])
        assert harness.dir_tree.get_dir(dst_dir).get_file_by_name(dst_name) is not None


def test_data_follows_a_directory_rename(h):
    write, _, _ = h.run('write')
    old_path = write['data']['target']
    rename, msg, critical = h.run('rename_dir')
    assert msg['result'] == 'success' and not critical
    assert not h.only_dir().locked
    assert not os.path.exists(h.path_of(old_path))
    read = h.dispatch('read')
    assert read['data']['target'] != old_path and read['data']['verify_data'] is True
    assert h.complete(read, h.execute(read)) is False
    assert h.dir_tree.read_checks['verified'] == 1
    corrupt(h, read)
    assert h.complete(read, h.execute(read)) is True


def test_names_created_in_the_root_differ_between_runs_with_one_seed(tmp_path):
    names = []
    for run in ('a', 'b'):
        random.seed(7)
        os.mkdir(tmp_path / run)
        harness = Harness(str(tmp_path / run))
        created = harness.run('mkdir')[0]['data']['target']
        renamed = harness.run('rename_dir')[0]['data']['new_name']
        names.append((created, renamed))
    (created_a, renamed_a), (created_b, renamed_b) = names
    assert created_a != created_b and renamed_a != renamed_b and len(renamed_a) == 64


def test_enoent_on_directory_rename_is_detected(h):
    work = h.dispatch('rename_dir')
    os.rename(h.path_of(work['data']['target']), h.path_of('/elsewhere'))
    assert h.complete(work, h.execute(work)) is True
    assert not h.only_dir().locked


@pytest.fixture
def fresh(tmp_path):
    harness = Harness(str(tmp_path))
    harness.run('mkdir')
    return harness


def test_rmdir_removes_a_directory_nothing_was_created_in(fresh):
    work, msg, critical = fresh.run('rmdir')
    assert work['data']['verify_empty'] is True
    assert msg['result'] == 'success' and not critical
    assert fresh.dir_tree.active == [] and not os.path.exists(fresh.path_of(work['data']['target']))


def test_rmdir_failing_on_a_directory_nothing_was_created_in_is_critical(fresh):
    work = fresh.dispatch('rmdir')
    open(fresh.path_of(work['data']['target'] + '/intruder'), 'w').close()
    msg = fresh.execute(work)
    assert msg['error_code'] in (errno.ENOTEMPTY, errno.EEXIST)
    assert fresh.complete(work, msg) is True
    assert not fresh.only_dir().locked


def test_rmdir_of_a_directory_with_files_fails_benignly(h):
    for _ in range(dirtree.HOT_FILES_PER_DIR):  # hot files don't count as known to exist
        h.run('touch')
    work, msg, critical = h.run('rmdir')
    assert work['data']['verify_nonempty'] is True
    assert msg['result'] == 'failed' and not critical
    assert h.only_dir() is not None


def test_rmdir_removing_a_directory_with_files_is_critical(h):
    for _ in range(dirtree.HOT_FILES_PER_DIR):
        h.run('touch')
    work = h.dispatch('rmdir')
    shutil.rmtree(h.path_of(work['data']['target']))
    os.mkdir(h.path_of(work['data']['target']))
    assert h.complete(work, h.execute(work)) is True


def test_operations_work_in_nested_directories(tmp_path):
    harness = Harness(str(tmp_path))
    while not any(d.depth > 1 for d in harness.dir_tree.active):
        _, msg, critical = harness.run('mkdir')
        assert msg['result'] == 'success' and not critical
    for d in harness.dir_tree.active:
        assert os.path.isdir(harness.path_of(d.path))
    for action in ['touch'] * 20 + ['write', 'read', 'stat', 'truncate', 'rename', 'rename_exist', 'rename_dir',
                                    'list', 'delete'] * 20:
        work = harness.dispatch(action)
        msg = harness.execute(work)
        assert harness.complete(work, msg) is False, msg
    assert harness.dir_tree.read_checks['verified'] > 0


# --- symlinks -----------------------------------------------------------------------------------------------------

def make_link(harness, monkeypatch, to_file=True, absolute=False):
    monkeypatch.setattr(request_actions, 'LINK_TO_FILE_RATIO', 1 if to_file else 0)
    monkeypatch.setattr(request_actions, 'ABSOLUTE_LINK_RATIO', 1 if absolute else 0)
    work, msg, critical = harness.run('symlink')
    assert msg['result'] == 'success' and not critical
    target = work['data']['target']
    return harness.dir_tree.get_dir(posixpath.dirname(target)).links[posixpath.basename(target)]


def link_path(harness, link):
    [d] = [d for d in harness.dir_tree.active if link in d.links.values()]
    return harness.path_of(f'{d.path}/{link.name}')


@pytest.mark.parametrize('absolute', [False, True])
@pytest.mark.parametrize('to_file', [True, False])
def test_a_symlink_reads_back_as_written_and_resolves_to_its_target(plain, monkeypatch, to_file, absolute):
    link = make_link(plain, monkeypatch, to_file, absolute)
    assert os.path.isabs(link.text) == absolute
    work, msg, critical = plain.run('readlink')
    assert msg['result'] == 'success' and not critical
    kind = 'file' if to_file else 'dir'
    assert work['data']['follow'] == kind and plain.dir_tree.link_checks == {'text': 1, kind: 1}


def test_a_symlink_holding_other_text_is_detected(plain, monkeypatch):
    link = make_link(plain, monkeypatch)
    os.remove(link_path(plain, link))
    os.symlink('./' + link.text, link_path(plain, link))  # still resolves to the same file
    work, msg, critical = plain.run('readlink')
    assert work['data']['follow'] == 'file' and 'follow_errno' not in msg['data'] and critical


def test_a_missing_symlink_is_detected(plain, monkeypatch):
    os.remove(link_path(plain, make_link(plain, monkeypatch)))
    _, msg, critical = plain.run('readlink')
    assert msg['error_code'] == errno.ENOENT and critical


@pytest.mark.parametrize('remove', ['delete', 'rename'])
def test_a_symlink_to_a_removed_file_dangles(plain, monkeypatch, remove):
    link = make_link(plain, monkeypatch)
    pin(plain, monkeypatch, posixpath.basename(link.to))
    plain.run(remove)
    work, msg, critical = plain.run('readlink')
    assert work['data']['follow'] == 'dangling' and msg['data']['follow_errno'] == errno.ENOENT and not critical
    open(plain.path_of(work['data']['follow_target']), 'w').close()  # recreated behind the controller's back
    assert plain.run('readlink')[2] is True


def test_a_symlink_resolving_to_another_inode_is_detected(plain, monkeypatch):
    link = make_link(plain, monkeypatch)
    d = plain.only_dir()
    f = d.get_file_by_name(posixpath.basename(link.to))
    path = plain.path_of(f'{d.path}/{f.name}')
    f.ino = os.stat(path).st_ino  # as an earlier operation saw it
    assert plain.run('readlink')[2] is False
    open(path + '.new', 'w').close()
    os.replace(path + '.new', path)
    assert plain.run('readlink')[2] is True


def test_a_symlink_target_with_a_job_in_flight_is_not_judged(plain, monkeypatch):
    link = make_link(plain, monkeypatch)
    pin(plain, monkeypatch, posixpath.basename(link.to))
    work, held = dispatch_held(plain, 'delete')
    readlink = plain.dispatch('readlink')
    assert 'follow' not in readlink['data']
    assert complete_held(plain, work, held, plain.execute(work)) is False
    assert plain.complete(readlink, plain.execute(readlink)) is False


@pytest.mark.parametrize('state', ['hot', 'existence unknown'])
def test_a_symlink_target_whose_existence_is_not_exact_is_not_judged(plain, monkeypatch, state):
    link = make_link(plain, monkeypatch)
    f = plain.only_dir().get_file_by_name(posixpath.basename(link.to))
    if state == 'hot':
        f.contended = True
    else:  # e.g. a failed write that may have created it
        f.ondisk = None
    assert 'follow' not in plain.dispatch('readlink')['data']


def test_a_symlink_target_is_held_until_the_result(plain, monkeypatch):
    link = make_link(plain, monkeypatch)
    work, held = dispatch_held(plain, 'readlink')
    assert plain.only_dir().get_file_by_name(posixpath.basename(link.to)) in held


@pytest.mark.parametrize('absolute', [False, True])
def test_a_relative_symlink_follows_its_directory_through_a_rename(plain, monkeypatch, absolute):
    make_link(plain, monkeypatch, absolute=absolute)
    plain.run('rename_dir')
    work, msg, critical = plain.run('readlink')
    assert not critical
    if absolute:  # points into the old path: dangling, and the controller no longer tracks what is there
        assert 'follow' not in work['data'] and msg['data']['follow_errno'] == errno.ENOENT
    else:
        assert work['data']['follow'] == 'file'


def test_a_name_changed_within_the_cache_window_is_not_judged_through_a_symlink(cached, monkeypatch):
    link = make_link(cached, monkeypatch)
    pin(cached, monkeypatch, posixpath.basename(link.to))
    cached.run('delete')
    assert 'follow' not in cached.dispatch('readlink')['data'], "a mount may still resolve the deleted name"
    cached.wait()
    assert cached.dispatch('readlink')['data']['follow'] == 'dangling'


def test_listings_expect_created_symlinks(plain, monkeypatch):
    work = plain.dispatch('symlink')
    assert plain.run('list')[2] is False, "a symlink in flight may be listed or not"
    msg = plain.execute(work)
    assert plain.run('list')[2] is False
    assert plain.complete(work, msg) is False
    checked = plain.dir_tree.listed_names_checked
    assert plain.run('list')[2] is False
    assert plain.dir_tree.listed_names_checked - checked == len(plain.only_dir()._files) + 1
    [link] = plain.only_dir().links.values()
    os.remove(link_path(plain, link))
    assert plain.run('list')[2] is True


def test_a_symlink_created_while_a_listing_ran_is_not_judged(plain, monkeypatch):
    listing, list_held = dispatch_held(plain, 'list')
    list_msg = plain.execute(listing)
    work, held = dispatch_held(plain, 'symlink')
    assert complete_held(plain, work, held, plain.execute(work)) is False
    assert complete_held(plain, listing, list_held, list_msg) is False


def test_a_directory_holding_a_symlink_is_not_empty(nested, monkeypatch):
    nested.pick['dir'] = nested.child
    link = make_link(nested, monkeypatch, to_file=False)
    rmdir = nested.dispatch('rmdir')
    assert rmdir['data']['verify_nonempty'] and not rmdir['data']['verify_empty']
    os.remove(link_path(nested, link))
    assert nested.complete(rmdir, nested.execute(rmdir)) is True, "rmdir removed a directory that held a symlink"


def test_deleting_a_symlink_updates_tracking_and_listings(plain, monkeypatch):
    link = make_link(plain, monkeypatch)
    path = link_path(plain, link)
    monkeypatch.setattr(request_actions, 'LINK_OP_RATIO', 1)
    work, msg, critical = plain.run('delete')
    assert work['data']['is_link'] and msg['result'] == 'success' and not critical
    assert not os.path.lexists(path) and link.ondisk is False
    assert plain.run('list')[2] is False
    os.symlink(link.text, path)  # reappeared behind the controller's back
    assert plain.run('list')[2] is True


def test_renaming_a_symlink_preserves_target_and_updates_listings(plain, monkeypatch):
    link = make_link(plain, monkeypatch)
    old_path = link_path(plain, link)
    monkeypatch.setattr(request_actions, 'LINK_OP_RATIO', 1)
    work, msg, critical = plain.run('rename')
    assert work['data']['is_link'] and msg['result'] == 'success' and not critical
    assert not os.path.lexists(old_path) and link.ondisk is False
    read_work, read_msg, read_crit = plain.run('readlink')
    assert read_msg['result'] == 'success' and not read_crit and read_work['data']['follow'] == 'file'
    assert posixpath.basename(read_work['data']['target']) == work['data']['rename_dest']
    assert plain.run('list')[2] is False


@pytest.mark.parametrize('op', ['delete', 'rename'])
def test_enoent_on_symlink_delete_or_rename_is_critical(plain, monkeypatch, op):
    link = make_link(plain, monkeypatch)
    os.remove(link_path(plain, link))
    monkeypatch.setattr(request_actions, 'LINK_OP_RATIO', 1)
    _, msg, critical = plain.run(op)
    assert msg['error_code'] == errno.ENOENT and critical


def test_a_symlink_is_held_busy_while_an_op_is_in_flight(plain, monkeypatch):
    link = make_link(plain, monkeypatch)
    monkeypatch.setattr(request_actions, 'LINK_OP_RATIO', 1)
    work, held = dispatch_held(plain, 'delete')
    assert link in held and link.busy == 1
    assert plain.only_dir().get_random_link() is None
    assert complete_held(plain, work, held, plain.execute(work)) is False
    assert link.busy == 0


def test_a_symlink_removed_while_a_listing_ran_is_not_judged(plain, monkeypatch):
    make_link(plain, monkeypatch)
    listing, list_held = dispatch_held(plain, 'list')
    list_msg = plain.execute(listing)
    monkeypatch.setattr(request_actions, 'LINK_OP_RATIO', 1)
    work, held = dispatch_held(plain, 'delete')
    assert complete_held(plain, work, held, plain.execute(work)) is False
    assert complete_held(plain, listing, list_held, list_msg) is False


def link_to_written(harness, monkeypatch, absolute=False):
    """A symlink to the file holding data, which every read, write and truncate then goes through."""
    f = written(harness.only_dir())
    pin(harness, monkeypatch, f.name)
    link = make_link(harness, monkeypatch, absolute=absolute)
    monkeypatch.setattr(request_actions, 'VIA_LINK_RATIO', 1)
    return link, f


@pytest.mark.parametrize('absolute', [False, True])
def test_data_written_through_a_symlink_is_verified_both_ways(plain, monkeypatch, absolute):
    link, f = link_to_written(plain, monkeypatch, absolute)
    for action in ('read', 'write', 'read', 'truncate', 'write'):
        work, msg, critical = plain.run(action)
        assert work['data']['via'].endswith(link.name) and work['data']['target'].endswith(f.name)
        assert msg['result'] == 'success' and not critical
    assert os.path.islink(link_path(plain, link))
    assert [plain.dir_tree.link_checks[f'{a} via'] for a in ('read', 'write', 'truncate')] == [2, 2, 1]
    monkeypatch.setattr(request_actions, 'VIA_LINK_RATIO', 0)
    work, _, critical = plain.run('read')
    assert 'via' not in work['data'] and work['data']['verify_data'] and work['data']['chunk_size'] and not critical


def test_corruption_read_through_a_symlink_is_detected(plain, monkeypatch):
    link_to_written(plain, monkeypatch)
    work = plain.dispatch('read')
    corrupt(plain, work)
    assert 'via' in work['data'] and plain.complete(work, plain.execute(work)) is True


@pytest.mark.parametrize('action', ['read', 'write', 'truncate'])
def test_a_symlink_reaching_another_file_is_detected(plain, monkeypatch, action):
    link, f = link_to_written(plain, monkeypatch)
    assert plain.run('read')[2] is False  # the inode is known
    other = next(n for n in file_names(plain) if n != f.name)
    path = link_path(plain, link)
    os.remove(path)
    os.symlink(other, path)
    assert plain.run(action)[2] is True


@pytest.mark.parametrize('action', ['read', 'write', 'truncate'])
def test_a_symlink_missing_under_a_data_operation_is_critical(plain, monkeypatch, action):
    link, _ = link_to_written(plain, monkeypatch)
    os.remove(link_path(plain, link))
    _, msg, critical = plain.run(action)
    assert msg['error_code'] == errno.ENOENT and critical


def test_a_data_operation_holds_its_symlink_and_file(plain, monkeypatch):
    link, f = link_to_written(plain, monkeypatch)
    work, held = dispatch_held(plain, 'write')
    assert link in held and f in held and plain.only_dir().get_random_link() is None
    assert complete_held(plain, work, held, plain.execute(work)) is False
    assert not link.busy and not f.busy


def test_data_operations_through_a_symlink_need_an_idle_existing_file(plain, monkeypatch):
    _, f = link_to_written(plain, monkeypatch)
    for attr, value in (('busy', 1), ('ondisk', False), ('contended', True)):
        before = getattr(f, attr)
        setattr(f, attr, value)
        assert 'via' not in plain.dispatch('read')['data'], attr
        setattr(f, attr, before)
    assert 'via' in plain.dispatch('read')['data']


# --- chmod ---------------------------------------------------------------------------------------------------------


def test_chmod_sets_the_mode_and_later_operations_see_it(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')  # learns the mode created by touch
    f = plain.only_dir().get_file_by_name(file_names(plain)[0])
    assert f.mode is not None
    work, msg, critical = plain.run('chmod')
    assert msg['result'] == 'success' and not critical
    assert f.mode == work['data']['new_mode'] and f.mode != 0  # adopted from the chmod result
    assert S_IMODE(os.stat(plain.path_of(work['data']['target'])).st_mode) == f.mode
    work, _, critical = plain.run('read')
    assert work['data']['expect_mode'] == f.mode and not critical


def test_the_mode_follows_a_rename(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    plain.run('chmod')
    mode = plain.only_dir().get_file_by_name(file_names(plain)[0]).mode
    work, _, _ = plain.run('rename')
    f = plain.only_dir().get_file_by_name(work['data']['rename_dest'])
    assert f.mode == mode
    pin(plain, monkeypatch, f.name)
    work, _, critical = plain.run('read')
    assert work['data']['expect_mode'] == mode and not critical


def test_a_renamed_hot_files_mode_is_not_trusted(plain, monkeypatch):
    # A contended source's overlapping results may have settled its mode wrongly, so the destination's mode is
    # unknown (like its inode and size) until an operation sees it: a lab soak attributed 0o755 to an inode
    # that had 0o644, because only the inode was cleared on the rename
    pin(plain, monkeypatch, file_names(plain)[0])
    f = plain.only_dir().get_file_by_name(file_names(plain)[0])
    plain.run('write')  # learns inode and mode while exclusive
    assert f.mode is not None and f.ino is not None
    f.contended = True  # as a hot file: overlapping results may have settled its state wrongly
    work, _, critical = plain.run('rename')
    dest = plain.only_dir().get_file_by_name(work['data']['rename_dest'])
    assert dest.ino is None and dest.mode is None and not critical
    pin(plain, monkeypatch, dest.name)
    work, _, critical = plain.run('read')
    assert work['data']['expect_mode'] is None and not critical


def test_chmod_through_a_hard_link_in_another_directory_is_seen_through_the_first_name(nested, monkeypatch):
    # Lab soak: a chmod on a hard link's other name (in another directory) changed the shared inode's mode,
    # but the first name still expected the old one
    parent, child = nested.parent, nested.child
    nested.pick['dir'] = child
    nested.run('touch')
    [src] = child._files
    monkeypatch.setattr(child, 'get_random_file', lambda: child.get_file_by_name(src.name))
    nested.run('write')  # learns inode and mode
    picks = iter([child, parent])
    monkeypatch.setattr(nested.dir_tree, 'get_random_dir', lambda: next(picks))
    work, msg, critical = nested.run('link')
    assert msg['result'] == 'success' and not critical
    sibling = parent.get_file_by_name(posixpath.basename(work['data']['link_dest']))
    assert sibling is not None and sibling.group is src.group
    monkeypatch.undo()
    nested.pick['dir'] = parent
    monkeypatch.setattr(parent, 'get_random_file', lambda: parent.get_file_by_name(sibling.name))
    work, msg, critical = nested.run('chmod')
    assert msg['result'] == 'success' and not critical
    assert src.mode == work['data']['new_mode'], "the mode change must reach the other name"
    nested.pick['dir'] = child
    monkeypatch.setattr(child, 'get_random_file', lambda: child.get_file_by_name(src.name))
    work, _, critical = nested.run('read')
    assert work['data']['expect_mode'] == src.mode and not critical


def test_a_chmod_whose_name_no_longer_resolves_still_reaches_the_other_names(plain, monkeypatch):
    # Lab soak: the chmod result's name lookup missed (the name's tracking entry was lost), so the other
    # name kept expecting the old mode and the next operation on it reported a spurious mode mismatch
    name = file_names(plain)[0]
    pin(plain, monkeypatch, name)
    plain.run('write')  # learns inode and mode
    d = plain.only_dir()
    f = d.get_file_by_name(name)
    work, msg, critical = plain.run('link')
    assert msg['result'] == 'success' and not critical
    sibling = d.get_file_by_name(posixpath.basename(work['data']['link_dest']))
    pin(plain, monkeypatch, sibling.name)
    work = plain.dispatch('chmod')
    message = plain.execute(work)
    del d.files_dict[dirtree.name_hash(sibling.name)]  # the name stopped resolving, as in the lab
    assert plain.complete(work, message) is False
    assert sibling.mode == f.mode == work['data']['new_mode']
    pin(plain, monkeypatch, name)
    work, _, critical = plain.run('read')
    assert work['data']['expect_mode'] == f.mode and not critical


def test_a_mode_changed_behind_the_controllers_back_is_detected(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    f = plain.only_dir().get_file_by_name(file_names(plain)[0])
    os.chmod(plain.path_of(f'{plain.only_dir().path}/{f.name}'), 0o777 if f.mode != 0o777 else 0o600)
    assert plain.run('read')[2] is True


def test_a_chmod_reporting_another_mode_is_detected(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    work = plain.dispatch('chmod')
    msg = plain.execute(work)
    msg['data']['mode'] = 0o777 if work['data']['new_mode'] != 0o777 else 0o600
    assert plain.complete(work, msg) is True


def test_modes_are_not_checked_when_check_mode_is_off(plain, monkeypatch):
    # SMB: the CIFS client synthesizes the mode bits it reports, so they cannot be compared
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    plain.dir_tree.check_mode = False
    work = plain.dispatch('chmod')
    msg = plain.execute(work)
    msg['data']['mode'] ^= 0o777
    assert plain.complete(work, msg) is False
    work = plain.dispatch('read')
    msg = plain.execute(work)
    msg['data']['mode'] ^= 0o777
    assert plain.complete(work, msg) is False


def test_chmod_of_a_missing_file_is_critical(plain, monkeypatch):
    pin(plain, monkeypatch, file_names(plain)[0])
    plain.run('write')
    work = plain.dispatch('chmod')
    os.remove(plain.path_of(work['data']['target']))
    msg = plain.execute(work)
    assert msg['error_code'] == errno.ENOENT and plain.complete(work, msg) is True


# --- hard links ---------------------------------------------------------------------------------------------------

def written(directory):
    [f] = [f for f in directory._files if f.data_pattern_len]
    return f


def hard_link(harness, monkeypatch, src, dst_dir=None):
    """A new name for src's inode in dst_dir (default: src's directory)."""
    [src_dir] = [d for d in harness.dir_tree.active if src in d._files]
    dirs = iter([src_dir, dst_dir or src_dir])
    with monkeypatch.context() as m:
        m.setattr(harness.dir_tree, 'get_random_dir', lambda: next(dirs))
        m.setattr(src_dir, 'get_random_file', lambda: src)
        work, msg, critical = harness.run('link')
    assert msg['result'] == 'success' and not critical
    new = work['data']['link_dest']
    return harness.dir_tree.get_dir(posixpath.dirname(new)).get_file_by_name(posixpath.basename(new))


def pick_in(harness, monkeypatch, f):
    """Requests target f (in nested, whose two directories rule out pin)."""
    [d] = [d for d in harness.dir_tree.active if f in d._files]
    harness.pick['dir'] = d
    monkeypatch.setattr(d, 'get_random_file', lambda: f)


def test_a_write_through_one_hard_link_is_expected_through_the_other(plain, monkeypatch):
    a = written(plain.only_dir())
    b = hard_link(plain, monkeypatch, a)
    pin(plain, monkeypatch, b.name)
    assert plain.run('write')[2] is False
    assert a.data_state() == b.data_state()
    pin(plain, monkeypatch, a.name)
    read = plain.dispatch('read')
    assert read['data']['verify_data'] and read['data']['expect_nlink'] == 2
    corrupt(plain, read)
    assert plain.complete(read, plain.execute(read)) is True


def test_a_hard_link_split_off_into_another_inode_is_detected(plain, monkeypatch):
    a = written(plain.only_dir())
    b = hard_link(plain, monkeypatch, a)
    path = plain.path_of(f'{plain.only_dir().path}/{b.name}')
    shutil.copy(path, path + '.new')
    os.replace(path + '.new', path)
    pin(plain, monkeypatch, a.name)
    _, msg, critical = plain.run('read')
    assert msg['data']['nlink'] == 1 and critical


def test_a_link_made_behind_the_controllers_back_is_detected(plain, monkeypatch):
    a = written(plain.only_dir())
    pin(plain, monkeypatch, a.name)
    assert plain.run('read')[2] is False
    os.link(plain.path_of(f'{plain.only_dir().path}/{a.name}'), plain.path_of('/extra'))
    assert plain.run('read')[2] is True


def test_a_missing_link_source_is_detected(plain, monkeypatch):
    pin(plain, monkeypatch, written(plain.only_dir()).name)
    work = plain.dispatch('link')
    os.remove(plain.path_of(work['data']['target']))
    msg = plain.execute(work)
    assert msg['error_code'] == errno.ENOENT and plain.complete(work, msg) is True


def test_deleting_one_hard_link_keeps_the_data_of_the_other(plain, monkeypatch):
    a = written(plain.only_dir())
    b = hard_link(plain, monkeypatch, a)
    pin(plain, monkeypatch, a.name)
    assert plain.run('delete')[2] is False
    pin(plain, monkeypatch, b.name)
    read, _, critical = plain.run('read')
    assert read['data']['verify_data'] and read['data']['expect_nlink'] == 1 and not critical


def test_hard_links_survive_renames_and_rename_overs(plain, monkeypatch):
    a = written(plain.only_dir())
    other = next(f for f in plain.only_dir()._files if f is not a)
    b = hard_link(plain, monkeypatch, a)
    pin(plain, monkeypatch, b.name)
    moved = plain.run('rename')[1]['data']['rename_dest']
    work = dispatch_rename_over(plain, monkeypatch, a.name, other.name)
    assert plain.complete(work, plain.execute(work)) is False
    pin(plain, monkeypatch, moved)
    assert plain.run('write')[2] is False
    pin(plain, monkeypatch, other.name)
    read, _, critical = plain.run('read')
    assert read['data']['verify_data'] and read['data']['expect_nlink'] == 2 and not critical


def test_a_job_on_a_hard_link_holds_the_other_names(plain, monkeypatch):
    a = written(plain.only_dir())
    b = hard_link(plain, monkeypatch, a)
    pin(plain, monkeypatch, a.name)
    _, held = dispatch_held(plain, 'write')
    assert b in held and b.busy


@pytest.mark.parametrize('dst', ['same inode', 'hot'])
def test_a_rename_over_the_model_cannot_follow_is_not_requested(plain, monkeypatch, dst):
    a = written(plain.only_dir())
    b = hard_link(plain, monkeypatch, a)
    if dst == 'hot':
        b = next(f for f in plain.only_dir()._files if f is not a and f is not b)
        b.contended = True
    picks = iter([a, b])
    monkeypatch.setattr(plain.only_dir(), 'get_random_file', lambda: next(picks))
    assert request_action('rename_exist', logger, plain.dir_tree) is None


def test_no_hard_links_while_names_may_be_cached(cached):
    assert request_action('link', logger, cached.dir_tree) is None


def test_a_hard_link_in_a_retired_directory_leaves_the_link_count_unknown(nested, monkeypatch):
    a = written(nested.parent)
    hard_link(nested, monkeypatch, a, nested.child)
    nested.dir_tree.retire(nested.child)
    assert nested.dir_tree.archive == [], "its data can still change through the other name"
    pick_in(nested, monkeypatch, a)
    read = nested.dispatch('read')
    assert read['data']['verify_data'] and read['data']['expect_nlink'] is None
    assert nested.complete(read, nested.execute(read)) is False


def test_retiring_a_hard_link_with_a_job_in_flight_leaves_the_other_names_unverified(nested, monkeypatch):
    """A write through a name whose directory retired is no longer applied to the other names."""
    a = written(nested.parent)
    b = hard_link(nested, monkeypatch, a, nested.child)
    pick_in(nested, monkeypatch, b)
    write, held = dispatch_held(nested, 'write')
    nested.dir_tree.retire(nested.child)
    assert complete_held(nested, write, held, nested.execute(write)) is False
    pick_in(nested, monkeypatch, a)
    read = nested.dispatch('read')
    assert not read['data']['verify_data'] and read['data']['expect_size'] is None
    assert nested.complete(read, nested.execute(read)) is False


@pytest.mark.parametrize('action', ['rename_exist', 'link'])
def test_a_hard_link_retired_while_its_inode_gets_another_name_keeps_the_names_together(nested, monkeypatch, action):
    """Seen in the lab: a linked file's directory retired while it was renamed over a file elsewhere. Writes through
    that file were then not expected through the inode's other name, whose next read saw the wrong size."""
    a = written(nested.parent)
    b = hard_link(nested, monkeypatch, a, nested.child)
    other = next(f for f in nested.parent._files if f is not a)
    dirs = iter([nested.child, nested.parent])
    with monkeypatch.context() as m:
        m.setattr(nested.dir_tree, 'get_random_dir', lambda: next(dirs))
        m.setattr(nested.child, 'get_random_file', lambda: b)
        m.setattr(nested.parent, 'get_random_file', lambda: other)
        work, held = dispatch_held(nested, action)
    msg = nested.execute(work)
    nested.dir_tree.retire(nested.child)
    assert msg['result'] == 'success' and complete_held(nested, work, held, msg) is False
    new = other if action == 'rename_exist' else nested.parent.get_file_by_name(
        posixpath.basename(work['data']['link_dest']))
    for f in (a, new, a, new, a):  # each read learns the size again, each write may change it
        pick_in(nested, monkeypatch, f)
        assert nested.run('read')[2] is False
        assert nested.run('write')[2] is False
        assert a.data_state() == new.data_state()


# --- controller ---------------------------------------------------------------------------------------------------

def _bare_controller(dir_tree, strict):
    c = object.__new__(Controller)
    c.logger = logger
    c._dir_tree = dir_tree
    c._strict = strict
    c._journal = None
    c.critical_errors = 0
    c.stop_event = threading.Event()
    c.test_stats = {'total': 0,
                    'success': {'total': 0, 'read': 0, 'stat': 0},
                    'failed': {'total': 0, 'read': 0, 'stat': 0}}
    return c


def test_strict_mode_stops_on_corruption(h):
    h.run('write')
    work = h.dispatch('read')
    corrupt(h, work)
    msg = h.execute(work)
    controller = _bare_controller(h.dir_tree, strict=True)
    controller._process_results('w1', Job(work), msg)
    assert controller.critical_errors == 1
    assert controller.stop_event.is_set()


def test_handler_exception_is_isolated(h):
    work = h.dispatch('read')
    msg = h.execute(work)
    del msg['data']['hash']
    controller = _bare_controller(h.dir_tree, strict=False)
    controller._process_results('w1', Job(work), msg)
    assert controller.critical_errors == 1
    assert not controller.stop_event.is_set()


# --- inodes renamed away ------------------------------------------------------------------------------------------

@pytest.mark.parametrize('hot', [True, False])
@pytest.mark.parametrize('action', ['stat', 'write'])
def test_an_operation_reaching_a_renamed_away_inode_is_detected(h, monkeypatch, action, hot):
    """Lab (run 5): a client reused the handle of a name renamed 6 s earlier, so the write went to the renamed file."""
    [f] = h.only_dir().files_dict.values()
    f.contended = hot
    pin(h, monkeypatch, f.name)
    h.run('stat')
    renamed, _, critical = h.run('rename')
    assert not critical
    old, new = h.path_of(renamed['data']['target']), h.path_of(posixpath.join(
        posixpath.dirname(renamed['data']['target']), renamed['data']['rename_dest']))
    work = h.dispatch(action)
    os.link(new, old)  # the name resolves to the old inode, as through a stale handle
    message = h.execute(work)
    assert message['result'] == 'success' and h.complete(work, message) is True


def test_a_write_dispatched_during_a_removal_may_reach_a_renamed_away_inode(h, monkeypatch):
    """Lab NFSv4.2 soak: a write sent while a delete of the same contended file was in flight resolved its name
    to an inode renamed away long before, through a stale resolution on its mount."""
    [f] = h.only_dir().files_dict.values()
    f.contended = True
    pin(h, monkeypatch, f.name)
    old_ino = h.run('write')[1]['data']['ino']
    renamed, _, critical = h.run('rename')
    assert not critical
    old, new = h.path_of(renamed['data']['target']), h.path_of(posixpath.join(
        posixpath.dirname(renamed['data']['target']), renamed['data']['rename_dest']))
    delete = h.dispatch('delete')
    write = h.dispatch('write')
    assert write['data']['ns_quiet'] is False and old_ino in write['data']['moved_inos']
    os.link(new, old)  # the name resolves to the old inode, as through a stale handle
    write_msg = h.execute(write)
    assert h.complete(delete, h.execute(delete)) is False
    assert write_msg['data']['ino'] == old_ino
    assert h.complete(write, write_msg) is False
    assert h.dir_tree.tolerated == {'renamed-away inode reached with a removal in flight': 1}


def test_a_renamed_away_inode_learned_later_is_detected(h, monkeypatch):
    """Lab (run 17): the rename was sent before any result had told the inode, and the bad read came before the first
    operation on the new name."""
    pin(h, monkeypatch, file_names(h)[0])
    renamed = h.run('rename')[0]['data']
    directory = posixpath.dirname(renamed['target'])
    old, new = h.path_of(renamed['target']), h.path_of(posixpath.join(directory, renamed['rename_dest']))
    os.link(new, old)
    assert h.run('stat')[2] is False  # not known to be wrong yet
    os.unlink(old)
    pin(h, monkeypatch, renamed['rename_dest'])
    assert h.run('stat')[2] is True
    assert h.run('stat')[2] is False, 'reported once'


def test_a_renamed_away_inode_is_remembered_across_its_next_rename(h, monkeypatch):
    """Lab (10:49:17): an operation on the old name while the inode was being renamed again made the check forget it."""
    [f] = h.only_dir().files_dict.values()
    pin(h, monkeypatch, f.name)
    ino = h.run('stat')[1]['data']['ino']
    moved = h.run('rename')[0]['data']
    pin(h, monkeypatch, moved['rename_dest'])
    second = h.dispatch('rename')
    assert f.moved_inos() == [], 'not checked while the next rename is in flight'
    assert not h.complete(second, h.execute(second))
    assert f.moved_inos() == [ino]


def test_an_inode_renamed_back_or_freed_is_not_reported(h, monkeypatch):
    h.run('touch')
    a, b = file_names(h)
    pin(h, monkeypatch, a)
    for src, dst in ((a, b), (b, a)):  # a's inode moves over b and back
        work = dispatch_rename_over(h, monkeypatch, src, dst)
        assert not h.complete(work, h.execute(work))
    assert h.run('stat')[2] is False
    assert h.only_dir().get_file_by_name(a).inode.ino is not None
    moved = h.run('rename')[0]['data']
    ino = moved['moved_inos'] or h.only_dir().get_file_by_name(a).moved_inos()
    assert ino, 'the rename must be recorded'
    pin(h, monkeypatch, moved['rename_dest'])
    h.run('delete')
    assert h.only_dir().get_file_by_name(a).moved_inos() == []  # the number may now belong to a new file


def test_truncate_reports_the_error_of_a_failed_close(h, monkeypatch):
    """Lab (10:04:09): the close failed, and the cleanup then reported 'I/O operation on closed file' instead."""
    class FailingClose(io.FileIO):
        def close(self):
            if not self.closed:
                super().close()
                raise OSError(errno.ESTALE, os.strerror(errno.ESTALE))
    work = h.dispatch('truncate')
    monkeypatch.setattr(client_actions, 'open', lambda path, mode: FailingClose(path, 'r+'), raising=False)
    message = h.execute(work)
    assert message['result'] == 'failed' and message['error_code'] == errno.ESTALE


def test_no_link_to_a_file_while_a_mutation_on_its_old_name_may_land(plain, monkeypatch):
    """Lab (10:17:51): the size seen through a new link was trusted while writes sent before the rename were pending."""
    name = file_names(plain)[0]
    plain.only_dir().get_file_by_name(name).contended = True
    pin(plain, monkeypatch, name)
    late = plain.dispatch('truncate')
    message = plain.execute(late)
    renamed = plain.run('rename')[0]['data']['rename_dest']
    pin(plain, monkeypatch, renamed)
    assert request_action('link', logger, plain.dir_tree) is None
    plain.complete(late, message)
    assert request_action('link', logger, plain.dir_tree) is not None


# --- xattrs --------------------------------------------------------------------------------------------------------

def _fake_xattrs(monkeypatch):
    """In-memory per-inode xattr store so xattr round-trip tests run on macOS as well as Linux."""
    store = {}

    def _ino(path):
        return os.stat(path).st_ino

    def setxattr(path, name, value):
        store.setdefault(_ino(path), {})[name] = bytes(value)

    def getxattr(path, name):
        attrs = store.get(_ino(path), {})
        if name not in attrs:
            raise OSError(errno.ENODATA if hasattr(errno, 'ENODATA') else errno.ENOENT, 'no attr')
        return attrs[name]

    def listxattr(path):
        return ['system.nfs4_acl'] + sorted(store.get(_ino(path), ()))

    def removexattr(path, name):
        attrs = store.get(_ino(path), {})
        if name not in attrs:
            raise OSError(errno.ENODATA if hasattr(errno, 'ENODATA') else errno.ENOENT, 'no attr')
        del attrs[name]

    monkeypatch.setattr(os, 'setxattr', setxattr, raising=False)
    monkeypatch.setattr(os, 'getxattr', getxattr, raising=False)
    monkeypatch.setattr(os, 'listxattr', listxattr, raising=False)
    monkeypatch.setattr(os, 'removexattr', removexattr, raising=False)
    return store


def test_xattr_set_get_list_remove_roundtrip(plain, monkeypatch):
    _fake_xattrs(monkeypatch)
    name = file_names(plain)[0]
    pin(plain, monkeypatch, name)
    work, msg, critical = plain.run('setxattr')
    assert msg['result'] == 'success' and not critical
    attr, val = work['data']['attr'], work['data']['value']
    f = plain.only_dir().get_file_by_name(name)
    assert f.xattrs == {attr: val}
    _, msg, critical = plain.run('getxattr')
    assert msg['result'] == 'success' and msg['data']['value'] == val and not critical
    _, msg, critical = plain.run('listxattr')
    assert msg['result'] == 'success' and msg['data']['attrs'] == [attr] and not critical
    _, msg, critical = plain.run('removexattr')
    assert msg['result'] == 'success' and not critical and f.xattrs == {}
    _, msg, critical = plain.run('listxattr')
    assert msg['result'] == 'success' and msg['data']['attrs'] == [] and not critical
    assert plain.dir_tree.observed_checks['xattr'] == 3


def test_xattr_changes_propagate_across_hard_links(plain, monkeypatch):
    _fake_xattrs(monkeypatch)
    name = file_names(plain)[0]
    pin(plain, monkeypatch, name)
    work, msg, critical = plain.run('link')
    assert msg['result'] == 'success' and not critical
    sibling = posixpath.basename(work['data']['link_dest'])
    work, msg, critical = plain.run('setxattr')
    assert msg['result'] == 'success' and not critical
    pin(plain, monkeypatch, sibling)
    _, msg, critical = plain.run('getxattr')
    assert msg['result'] == 'success' and msg['data']['value'] == work['data']['value'] and not critical
    _, msg, critical = plain.run('removexattr')
    assert msg['result'] == 'success' and not critical
    pin(plain, monkeypatch, name)
    _, msg, critical = plain.run('listxattr')
    assert msg['result'] == 'success' and msg['data']['attrs'] == [] and not critical


def test_xattr_mismatch_is_critical(plain, monkeypatch):
    store = _fake_xattrs(monkeypatch)
    name = file_names(plain)[0]
    pin(plain, monkeypatch, name)
    work, _, critical = plain.run('setxattr')
    assert not critical
    ino = os.stat(plain.path_of(work['data']['target'])).st_ino
    store[ino][work['data']['attr']] = b'corrupted'
    assert plain.run('getxattr')[2] is True
    store[ino]['user.pyfs_extra'] = b'surprise'
    assert plain.run('listxattr')[2] is True


def test_unsupported_xattrs_are_benign_and_disable_further_xattr_requests(plain, monkeypatch):
    def raise_enotsup(*args, **kwargs):
        raise OSError(errno.ENOTSUP, os.strerror(errno.ENOTSUP))

    monkeypatch.setattr(os, 'setxattr', raise_enotsup, raising=False)
    name = file_names(plain)[0]
    pin(plain, monkeypatch, name)
    _, msg, critical = plain.run('setxattr')
    assert msg['result'] == 'failed' and msg['error_code'] == error_codes.UNSUPPORTED and not critical
    assert plain.dir_tree.xattrs_supported is False
    for action in ('setxattr', 'getxattr', 'listxattr', 'removexattr'):
        assert request_action(action, logger, plain.dir_tree) is None
