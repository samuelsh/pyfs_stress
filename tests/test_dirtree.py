import os
import random
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from tree import dirtree
from tree.dirtree import HOT_FILES_PER_DIR, DirTree, Directory, File


def make_dir(dt):
    d = dt.new_dir()
    dt.activate(d)
    dt.mkdir_finished(d.path)
    return d


def test_new_dirs_nest_under_active_dirs_up_to_max_depth():
    dt = DirTree()
    assert dt.get_random_dir() is None
    for _ in range(500):
        d = dt.new_dir()
        if d is None:  # limit reached: retire one to make room
            dt.retire(random.choice(dt.active))
            continue
        assert d.path == f'{d.parent.path}/{d.name}' and len(d.name) == 64
        assert dt.get_dir(d.path) is d
        dt.activate(d)
        dt.mkdir_finished(d.path)
        assert len(dt.active) <= dirtree.MAX_ACTIVE_DIRS
    depths = {d.depth for d in dt.active}
    assert max(depths) == dirtree.MAX_DIR_DEPTH and min(depths) >= 1


def test_one_mkdir_at_a_time_and_failed_ones_are_forgotten():
    dt = DirTree()
    d = dt.new_dir()
    assert dt.get_dir(d.path) is d and not d.ondisk
    assert dt.get_random_dir() is None
    assert dt.new_dir() is None
    dt.mkdir_finished(d.path)  # failed: never activated
    assert dt.get_dir(d.path) is None
    d = make_dir(dt)
    assert dt.get_random_dir() is d


def test_dir_is_renamed_only_after_the_jobs_beneath_it_drain():
    dt = DirTree()
    parent = make_dir(dt)
    child = Directory(dt.file_names, parent=parent)
    parent.children[child.name] = child
    dt.activate(child)
    dt.active.remove(child)  # only parent can be picked
    parent.busy = 1  # e.g. a write in child holds child and parent
    assert dt.drained_dir() is None
    assert parent.locked and child.blocked
    assert dt.get_random_dir() is None and dt.new_dir().parent is dt.root
    parent.busy = 0
    assert dt.drained_dir() is parent
    old_path = child.path
    parent.rename('renamed')
    assert child.path == '/renamed/' + child.name and dt.get_dir(child.path) is child
    assert dt.get_dir(old_path) is None


def test_dir_that_never_drains_is_given_up(monkeypatch):
    """Seen in the lab: jobs that never returned kept the first directory picked locked for the whole run."""
    dt = DirTree()
    stuck = make_dir(dt)
    stuck.busy = 1
    assert dt.drained_dir() is None and stuck.locked
    monkeypatch.setattr(dirtree.time, 'monotonic', lambda: float('inf'))
    assert dt.drained_dir() is None
    assert not stuck.locked and dt.get_random_dir() is stuck


def test_retired_dir_is_forgotten_but_its_subdirs_still_resolve():
    dt = DirTree()
    parent = make_dir(dt)
    child = Directory(dt.file_names, parent=parent)
    parent.children[child.name] = child
    dt.activate(child)
    parent.touch()
    dt.retire(parent)
    assert dt.get_dir(parent.path) is None and parent not in dt.active
    assert not parent.files_dict and not parent._files
    assert dt.get_dir(child.path) is child
    assert dt.get_dir('/nonexistent') is None


def test_directory_touch_and_get():
    gen = iter(['file_a', 'file_b', 'file_c'])
    d = Directory(gen)
    name = d.touch()
    assert name == 'file_a'
    f = d.get_file_by_name('file_a')
    assert f is not None
    assert f.name == 'file_a'


def test_directory_get_random_file_empty():
    d = Directory(iter([]))
    assert d.get_random_file() is None


def test_directory_rename_file():
    gen = iter(['original'])
    d = Directory(gen)
    d.touch()
    f = d.get_file_by_name('original')
    f.ondisk = True
    state = {'write_id': 7, 'chunk_size': 4096, 'hash': 123, 'offset': 100, 'size': 4196, 'size_known': True,
             'ino': 42, 'mode': 0o644, 'xattrs': {}}
    new_f = d.rename_file('original', 'renamed', state)
    assert new_f.name == 'renamed'
    assert new_f.data_state() == state
    old_f = d.get_file_by_name('original')
    assert old_f is not None
    assert old_f.ondisk is False


def test_file_removal_starts_empty_unverified_incarnation():
    f = File(name='f')
    f.set_data_state({'write_id': 7, 'chunk_size': 4096, 'hash': 123, 'offset': 100, 'size': 4196,
                      'size_known': True, 'ino': 42})
    ns_gen, write_gen = f.ns_gen, f.write_gen
    f.begin_remove()
    assert (f.ns_gen, f.write_gen) == (ns_gen + 1, write_gen + 1)
    assert not f.ns_quiet and not f.verifiable
    assert f.data_state()['chunk_size'] == 0
    f.begin_write()
    f.end_remove()
    f.end_write(True)
    assert f.ns_quiet
    assert not f.verifiable, "a write dispatched while the removal was in flight is ambiguous"


def test_busy_file_is_not_picked_unless_contended():
    d = Directory(iter(['only']))
    d.touch()
    f = d.get_file_by_name('only')
    assert d.get_random_file() is f
    f.busy = 1
    assert all(d.get_random_file() is None for _ in range(50))
    f.contended = True
    assert d.get_random_file() is f


def test_hot_files_are_capped_and_refilled_after_removal():
    d = Directory(iter(f'f{i}' for i in range(20)), contended_op_ratio=1)
    for _ in range(HOT_FILES_PER_DIR + 2):
        d.touch()
    assert len(d.hot) == HOT_FILES_PER_DIR and all(f.contended for f in d.hot)
    assert sum(f.contended for f in d.files_dict.values()) == HOT_FILES_PER_DIR
    for f in d.files_dict.values():
        f.busy = 1
    assert d.get_random_file() in d.hot  # ratio 1: always a hot pick, busy or not
    removed = d.hot[0]
    removed.begin_remove()
    d.touch()
    assert removed not in d.hot and len(d.hot) == HOT_FILES_PER_DIR


def test_no_hot_files_without_contention():
    d = Directory(iter(['a', 'b']), contended_op_ratio=0)
    d.touch()
    d.touch()
    assert d.hot == [] and not any(f.contended for f in d.files_dict.values())


def test_idle_removed_names_are_pruned_on_pick(monkeypatch):
    monkeypatch.setattr(dirtree, 'PRUNE_ON_PICK', 1)
    d = Directory(iter(f'f{i}' for i in range(50)))
    for _ in range(50):
        d.touch()
    files = list(d.files_dict.values())
    for f in files:
        f.ondisk = True
    for f in files[:30]:
        f.begin_remove()
        f.end_remove()
        f.ondisk = False
    files[0].busy = 1  # a removed name with a job in flight stays tracked
    files[1].ondisk = True  # recreated by a write: not gone
    for _ in range(2000):
        d.get_random_file()
    assert set(d.files_dict.values()) == {files[0], files[1]} | set(files[30:])
    assert sorted(f.slot for f in d.files_dict.values()) == list(range(len(d.files_dict)))
    assert all(d._files[f.slot] is f for f in d.files_dict.values())


def test_pruned_hot_file_is_not_picked_again(monkeypatch):
    """Seen in the e2e test once listings were checked: ops kept going to a pruned hot file through the hot list,
    recreating and renaming names the model no longer tracked."""
    monkeypatch.setattr(dirtree, 'PRUNE_ON_PICK', 1)
    d = Directory(iter(['hot']), contended_op_ratio=0.5)
    d.touch()
    f = d.get_file_by_name('hot')
    f.ns_gen = 1  # renamed away, not recreated
    for _ in range(50):
        d.get_random_file()
    assert d.get_file_by_name('hot') is None and not d.hot
    assert all(d.get_random_file() is None for _ in range(20))


def test_repeated_name_replaces_tracked_file():
    d = Directory(iter(['same', 'other', 'same']))
    d.touch()
    d.touch()
    d.touch()
    assert len(d.files_dict) == len(d._files) == 2
    assert d.get_file_by_name('same') in d._files


def test_dropping_a_replaced_file_keeps_the_new_files_name_entry():
    # Lab soak: dropping the replaced file deleted the new file's name entry, so results for the name
    # (a chmod among them) could no longer resolve to a tracked file
    d = Directory(iter(['same']))
    old = d.new_file('same')
    new = d.new_file('same')
    d._drop(old)
    assert d.get_file_by_name('same') is new


def test_a_replaced_file_leaves_the_hot_list():
    d = Directory(iter(['same', 'same']), contended_op_ratio=1)
    d.touch()
    [old] = d.files_dict.values()
    d.touch()
    assert old not in d.hot

