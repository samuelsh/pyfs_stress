import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from tree.dirtree import DirTree, Directory, File


def test_append_and_get_size():
    dt = DirTree()
    assert dt.get_size() == 1  # root node
    dt.append_node()
    assert dt.get_size() == 2
    dt.append_node()
    assert dt.get_size() == 3


def test_get_last_node_tag():
    dt = DirTree()
    assert dt.get_last_node_tag() == 'Root'
    dt.append_node()
    tag = dt.get_last_node_tag()
    assert tag != 'Root'
    assert len(tag) == 64


def test_get_dir_by_name():
    dt = DirTree()
    dt.append_node()
    name = dt.get_last_node_tag()
    node = dt.get_dir_by_name(name)
    assert node is not None
    assert node.data.name == name


def test_get_dir_by_name_missing():
    dt = DirTree()
    assert dt.get_dir_by_name('nonexistent') is None


def test_remove_dir_by_name():
    dt = DirTree()
    dt.append_node()
    name = dt.get_last_node_tag()
    result = dt.remove_dir_by_name(name)
    assert result == 1
    assert dt.get_dir_by_name(name) is None


def test_remove_dir_by_name_missing():
    dt = DirTree()
    result = dt.remove_dir_by_name('nonexistent')
    assert result == 0


def test_get_random_dir_synced_empty():
    dt = DirTree()
    assert dt.get_random_dir_synced() is None


def test_nids_returns_copy():
    dt = DirTree()
    dt.append_node()
    nids1 = dt.nids
    nids2 = dt.nids
    assert nids1 == nids2
    assert nids1 is not nids2  # must be a copy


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
    state = {'data_pattern': 7, 'chunk_size': 4096, 'hash': 123, 'offset': 100, 'size': 4196}
    new_f = d.rename_file('original', 'renamed', state)
    assert new_f.name == 'renamed'
    assert new_f.data_state() == state
    old_f = d.get_file_by_name('original')
    assert old_f is not None
    assert old_f.ondisk is False


def test_file_removal_starts_empty_unverified_incarnation():
    f = File(name='f')
    f.set_data_state({'data_pattern': 7, 'chunk_size': 4096, 'hash': 123, 'offset': 100, 'size': 4196})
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


def test_directory_delete_file():
    gen = iter(['to_delete'])
    d = Directory(gen)
    d.touch()
    assert d.get_file_by_name('to_delete') is not None
    d.delete_file_by_name('to_delete')
    assert d.get_file_by_name('to_delete') is None

