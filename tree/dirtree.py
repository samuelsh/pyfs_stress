import threading
import xxhash
import random

import uuid

import treelib

from utils.shell_utils import StringUtils

EMPTY_HASH = xxhash.xxh64(b'').intdigest()


def name_hash(name):
    return xxhash.xxh64(name.encode()).hexdigest()


class TreeNode:
    def __init__(self, tag, identifier, data, parent=None):
        self.tag = tag
        self.identifier = identifier
        self.data = data
        self.parent = parent


class Tree:
    def __init__(self):
        self._nodes = {}

    def create_node(self, tag, identifier, parent=None, data=None):
        self._nodes[identifier] = TreeNode(tag, identifier, data, parent=parent)
        return self._nodes[identifier]

    def get_node(self, identifier):
        try:
            return self._nodes[identifier]
        except KeyError:
            return None

    def remove_node(self, identifier):
        try:
            del self._nodes[identifier]
        except KeyError:
            return 0
        return 1

    def size(self):
        return len(self._nodes)


class DirTree(object):
    def __init__(self, file_names=None):
        self._lock = threading.RLock()
        self._dir_tree = Tree()
        self._tree_base = self._dir_tree.create_node('Root', 'root')
        self._last_node = self._tree_base
        if file_names:
            self.file_names = StringUtils.string_from_file_generator(file_names)
        else:
            self.file_names = StringUtils.random_string_generator()
        self._nids = {}
        self.synced_nodes = {}

    def append_node(self):
        with self._lock:
            directory = Directory(self.file_names)
            name = directory.name
            nid = name_hash(name)
            self._nids[nid] = name
            new_node = self._dir_tree.create_node(name, nid, parent=self._tree_base.identifier, data=directory)
            self._last_node = new_node

    @property
    def last_node(self):
        with self._lock:
            return self._last_node

    @property
    def nids(self):
        with self._lock:
            return dict(self._nids)

    @nids.setter
    def nids(self, value):
        with self._lock:
            self._nids = value

    def get_size(self):
        with self._lock:
            return self._dir_tree.size()

    def get_last_node_tag(self):
        with self._lock:
            return self._last_node.tag

    def get_dir_by_name(self, name):
        with self._lock:
            return self._dir_tree.get_node(name_hash(name))

    def remove_dir_by_name(self, name):
        with self._lock:
            return self._dir_tree.remove_node(name_hash(name))

    def remove_nid(self, nid):
        with self._lock:
            del self._nids[nid]

    def add_synced_node(self, nid, name):
        with self._lock:
            self.synced_nodes[nid] = name

    def remove_synced_node(self, nid):
        with self._lock:
            del self.synced_nodes[nid]

    def retire_dir(self, name):
        """Stop tracking a directory (it stays on disk). Missing entries are ignored."""
        with self._lock:
            nid = name_hash(name)
            self._dir_tree.remove_node(nid)
            self.synced_nodes.pop(nid, None)
            self._nids.pop(nid, None)

    def get_last_node_data(self):
        with self._lock:
            return self._last_node.data

    def get_random_dir(self):
        with self._lock:
            try:
                return self._dir_tree.get_node(random.choice(list(self._nids.keys())))
            except IndexError:
                return None

    def get_random_dir_synced(self):
        with self._lock:
            try:
                return self._dir_tree.get_node(random.choice(list(self.synced_nodes.keys())))
            except IndexError:
                return None

    def get_random_dir_not_synced(self):
        with self._lock:
            try:
                return self._dir_tree.get_node(self._nids.popitem()[0])
            except KeyError:
                return None

    def get_random_dir_name(self):
        with self._lock:
            return self._dir_tree.get_node(random.choice(list(self._nids.keys()))).tag

    def get_random_dir_files(self):
        with self._lock:
            rand_dir = self.get_random_dir()
            if not rand_dir:
                return "/nodir/nofiles"
            num_files = len(rand_dir.data.files)
            if num_files == 0:
                return "/{0}/nofiles".format(rand_dir.tag)
            if num_files == 1:
                max_files = 1
            else:
                max_files = random.randint(1, num_files)
                if max_files > 10:
                    max_files = 10
            files = rand_dir.data.get_random_files(max_files)
            filepaths = ""
            for f in files:
                if f.ondisk:
                    filepaths += "/{0}/{1},".format(rand_dir.tag, f.name)
            if not filepaths:
                filepaths = "/{0}/nofiles".format(rand_dir.tag)
            return filepaths


def build_recursive_tree(tree, base, depth, width):
    """
    Args:
        tree: Tree
        base: Node
        depth: int
        width: int
    """
    if depth >= 0:
        depth -= 1
        for _ in range(width):
            directory = Directory(None)
            tree.create_node("{0}".format(directory.name), name_hash(directory.name),
                             parent=base.identifier, data=directory)
        dirs_nodes = tree.children(base.identifier)
        for dir_node in dirs_nodes:
            newbase = tree.get_node(dir_node.identifier)
            build_recursive_tree(tree, newbase, depth, width)
    else:
        return


class Directory(object):
    def __init__(self, file_names_generator):
        self._lock = threading.RLock()
        self.file_names_generator = file_names_generator
        self._name = StringUtils.get_random_string_nospec(64)
        self.ondisk = False
        self.checksum = 0
        self.creation_time = None
        self.size = 0
        self.files = []
        self.files_dict = {}

    @property
    def name(self):
        return self._name

    def touch(self):
        with self._lock:
            new_file = File(self.file_names_generator)
            self.files_dict[name_hash(new_file.name)] = new_file
            return new_file.name

    def get_file_by_name(self, name):
        with self._lock:
            try:
                return self.files_dict[name_hash(name)]
            except KeyError:
                return None

    def get_random_file(self):
        with self._lock:
            try:
                return random.choice(list(self.files_dict.values()))
            except IndexError:
                return None

    def get_random_files(self, f_number=10):
        with self._lock:
            try:
                return random.sample(list(self.files_dict.values()), f_number)
            except (IndexError, ValueError):
                return None

    def delete_file_by_name(self, name):
        with self._lock:
            del self.files_dict[name_hash(name)]

    def rename_file(self, source_name, dest_name):
        """Track source_name as moved to dest_name. The new File keeps the source's data state."""
        with self._lock:
            source = self.files_dict[name_hash(source_name)]
            new_file = File(name=dest_name)
            new_file.copy_data_state(source)
            self.files_dict[name_hash(new_file.name)] = new_file
            source.ondisk = False
            return new_file

    def delete_random_file(self):
        with self._lock:
            del self.files_dict[random.choice(list(self.files_dict.keys()))]

    def delete_random_files(self, f_number):
        with self._lock:
            for f in random.sample(list(self.files_dict.keys()), f_number):
                del self.files_dict[f]


class File(object):
    def __init__(self, file_name_generator=None, name=None):
        # self._name = StringUtils.get_random_string_nospec(64)
        self._name = next(file_name_generator) if file_name_generator else name
        # Last completed write: the byte range [data_pattern_offset, data_pattern_offset + data_pattern_len)
        # is expected to hash to data_pattern_hash
        self.data_pattern = 0
        self.data_pattern_len = 0
        self.data_pattern_hash = EMPTY_HASH
        self.data_pattern_offset = 0
        self.uuid = uuid.uuid4().hex[-5:]  # Unique session ID, will be modified on each file modify action
        self.tid = 0  # incremental transaction id for each file
        self.last_actions = []
        self.creation_time = None
        self.modify_time = None
        self.ondisk = False
        self.size = 0
        # Verification bookkeeping. Updated by the controller when a request is dispatched and when its
        # response arrives, so checks never depend on client clocks.
        self.write_gen = 0  # bumped on every dispatched data mutation (write, truncate, rename_exist onto it)
        self.pending_writes = 0  # dispatched data mutations still waiting for a response
        self.write_overlap = False  # a mutation overlapped another one or failed since the file was last quiet
        self.verifiable = True  # the last-write range/hash reliably describe the data on disk
        self.ns_gen = 0  # bumped on every dispatched delete/rename of this name
        self.removed = False  # a delete/rename of this name has been dispatched

    @property
    def name(self):
        return self._name

    @name.setter
    def name(self, new_name):
        self._name = new_name

    def begin_write(self):
        if self.pending_writes:
            self.write_overlap = True
        self.pending_writes += 1
        self.write_gen += 1
        self.verifiable = False

    def end_write(self, ok):
        self.pending_writes = max(0, self.pending_writes - 1)
        if not ok:
            self.write_overlap = True
        if self.pending_writes == 0:
            self.verifiable = not self.write_overlap
            self.write_overlap = False

    def begin_remove(self):
        self.ns_gen += 1
        self.removed = True

    def copy_data_state(self, other):
        self.data_pattern = other.data_pattern
        self.data_pattern_len = other.data_pattern_len
        self.data_pattern_hash = other.data_pattern_hash
        self.data_pattern_offset = other.data_pattern_offset
        self.size = other.size
