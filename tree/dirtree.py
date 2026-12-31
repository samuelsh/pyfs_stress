import os
import posixpath
import xxhash
import random
import time
from collections import Counter

import uuid

from utils.shell_utils import StringUtils

EMPTY_HASH = xxhash.xxh64(b'').intdigest()
MAX_ACTIVE_DIRS = 10
MAX_DIR_DEPTH = 3  # levels below the mount point
DRAIN_TIMEOUT = 30  # seconds a directory stays locked waiting for its jobs before another one is tried
# Share of file picks that go to a directory's hot files. Only hot files take overlapping operations; every other
# file has at most one operation in flight, so its expected state is exact when a request is dispatched.
CONTENDED_OP_RATIO = 0.2
HOT_FILES_PER_DIR = 4
# Ops on removed names only get ENOENT; without pruning their share keeps growing in long runs
PRUNE_ON_PICK = 0.5
MAX_ARCHIVE = 100_000  # files of retired directories kept for re-reads, about 25 MB
clock = time.monotonic  # namespace change times, compared against DirTree.name_cache_s


def name_hash(name):
    return xxhash.xxh64(name.encode()).hexdigest()


class DirTree(object):
    """Expected filesystem state. Not thread-safe: owned and mutated only by the controller thread.

    Directories form a tree under `root` (the mount point). Paths are computed from the parent chain, never stored,
    so a request target like '/a/b/file' is resolved by walking `children` from the root."""
    def __init__(self, file_names=None):
        if file_names:
            self.file_names = StringUtils.string_from_file_generator(file_names)
        else:
            self.file_names = StringUtils.random_string_generator()
        self.contended_op_ratio = CONTENDED_OP_RATIO
        # With an NFS lookup cache, a mount may resolve a path to what it named up to acdirmax seconds ago; 0 without
        self.name_cache_s = 0
        # False on SMB mounts with noserverino: inode numbers are invented per mount, so neither the number nor
        # the link count of a file can be compared with what another mount saw
        self.check_ino = True
        # False on SMB: CIFS synthesizes mode bits from the mount options, so they cannot be compared
        self.check_mode = True
        # Flipped to False on the first UNSUPPORTED xattr error so unsupported mounts stop dispatching xattr ops
        self.xattrs_supported = True
        self.root = Directory(self.file_names)
        self.root.ondisk = True
        self.active = []  # created on disk and not retired: these take file operations
        self._draining = None  # locked for a rename or rmdir, waiting for the jobs beneath it to finish
        self._drain_deadline = 0
        self._mkdir_in_flight = False
        self.seq = 0  # bumped on every dispatch; File.last_active compares against it
        self.read_checks = Counter()  # successful reads by outcome: verified, verified_empty, skipped
        self.listed_names_checked = 0
        self.observed_checks = Counter()  # inode and size seen by operations, compared with the expected ones
        self.tolerated = Counter()  # suspicious results let through although their cause is not known
        self.link_checks = Counter()  # readlink results: link text compared, and what the link resolved to
        self.archive = []  # (directory, name, expected content) of files in retired directories; they never change
        self.old_data_checked = 0
        self.retired_links = {}  # path -> LinkGroup of a hard-linked file retired with a job in flight
        # Stamped into every written block. Not derived from --seed, so reruns with the same seed write different data
        self.run_id = int.from_bytes(os.urandom(8), 'big') >> 1
        self.last_write_id = 0
        self.scrub_checks = Counter()  # regions scrubbed by reads: regions, with_data, stamps

    def next_write_id(self):
        self.last_write_id += 1
        return self.last_write_id

    def hold(self, held):
        """A job involving `held` was dispatched."""
        self.seq += 1
        for x in held:
            x.busy += 1
            x.last_active = self.seq

    def release(self, held):
        """The result of a job involving `held` was processed."""
        for x in held:
            x.busy -= 1
            x.last_active = self.seq

    def new_dir(self):
        """Track a new directory under the root or an active directory not yet at MAX_DIR_DEPTH, for a mkdir to
        create. One mkdir at a time, so the tree nests instead of starting with a burst of top-level directories;
        None while one is in flight or once enough directories are active."""
        if self._mkdir_in_flight or len(self.active) >= MAX_ACTIVE_DIRS:
            return None
        parent = random.choice([self.root] + [d for d in self.active if d.depth < MAX_DIR_DEPTH and not d.blocked])
        d = Directory(self.file_names, self.contended_op_ratio, parent=parent, name_cache_s=self.name_cache_s)
        if parent is self.root:
            d._name = self.in_root(d._name)
        parent.children[d.name] = d
        self._mkdir_in_flight = True
        return d

    def in_root(self, name):
        """Earlier runs leave their top-level directories on the export and --seed repeats the random names, so a
        name created in the root carries this run's id (lab: a rename_dir got EEXIST on a name from a run the day
        before)."""
        return f'{self.run_id:016x}{name[16:]}'

    def mkdir_finished(self, path):
        """The mkdir of path has a result; a directory it failed to create is forgotten."""
        self._mkdir_in_flight = False
        d = self.get_dir(path)
        if d is not None and not d.ondisk:
            del d.parent.children[d.name]

    def get_dir(self, path, retired=False):
        """The tracked directory at path, or None if it is unknown or (unless `retired`) retired."""
        d = self.root
        for name in filter(None, path.split('/')):
            d = d.children.get(name)
            if d is None:
                return None
        return None if d.retired and not retired else d

    def activate(self, d):
        d.ondisk = True
        self.active.append(d)

    def files_by_inode(self, ino):
        """Every tracked file currently believed to be inode `ino`, across the active directories."""
        return [f for d in self.active for f in d._files if f.ino == ino]

    def unsure_name(self, f):
        """With a lookup cache, another mount may still resolve f's name to what it named before: it changed within
        name_cache_s. Mounts cache (directory, name) pairs, so a rename of a directory above leaves the names beneath
        resolving afresh."""
        return bool(self.name_cache_s) and f.name_changed_at > clock() - self.name_cache_s

    def stale_mutation(self, f):
        """A write or truncate was sent on a name that changed within name_cache_s. Through a stale cache entry it may
        land on the inode the name used to have, under whatever name that inode was renamed to since. (f's own data
        is unknown already: the request is handled as racing a removal.)"""
        seen, since = set(), clock() - self.name_cache_s
        moved, source = f.renamed_to, f
        while moved is not None and moved not in seen and source.name_changed_at > since:
            seen.add(moved)
            moved.verifiable, moved.size_known = False, False
            moved.renamed_from = source  # keeps it unverifiable until the mutation finishes
            moved, source = moved.renamed_to, moved

    def retire(self, d):
        """Stop picking d and forget its files, archiving those whose content is known. It stays on disk and in its
        parent, so its subdirectories still resolve."""
        d.retired = True
        self.active.remove(d)
        for f in d._files:
            if f.content_known and not self.unsure_name(f) and f.group is None:  # a sibling may still change it
                self._archive((d, f.name, f.expected_content()))
            if f.busy:  # a job on the inode may report through this name only, so its siblings would miss it
                for s in f.siblings():
                    s.verifiable, s.size_known, s.xattrs = False, False, None
                if f.group is not None:  # the job may give the inode another tracked name
                    self.retired_links[f'{d.path}/{f.name}'] = f.group
            f.leave_group(still_linked=bool(f.ondisk))
        d.files_dict.clear()
        d._files.clear()
        d.hot = []

    def _archive(self, entry):
        if len(self.archive) < MAX_ARCHIVE:
            self.archive.append(entry)
        else:  # ponytail: random replacement keeps memory bounded; old files lose coverage in very long runs
            self.archive[random.randrange(MAX_ARCHIVE)] = entry

    def expected_state(self):
        """Every file whose content is known exactly, as JSON lines for re-verification (--verify). Paths under a
        directory with a rename or rmdir pending may still change, so those files are left out."""
        known = [(d, f.name, f.expected_content()) for d in self.active for f in d._files
                 if f.content_known and not self.unsure_name(f)]
        for d, name, content in self.archive + known:
            if not d.blocked:
                yield dict(content, target=f'{d.path}/{name}', run_id=self.run_id)

    def get_random_dir(self):
        """A random active directory that may take new operations, or None."""
        if not self.active:
            return None
        d = random.choice(self.active)
        return None if d.blocked else d

    def drained_dir(self, prefer_empty=False):
        """An active directory with nothing in flight beneath it, for a rename or rmdir, or None. The pick is locked
        at once so nothing new starts beneath it; later calls return None until its jobs have drained, then return
        it. The caller unlocks it when the result is processed."""
        if self._draining is None:
            empty = [d for d in self.active if d.known_empty and not d.blocked] if prefer_empty else []
            d = random.choice(empty) if empty else self.get_random_dir()
            if d is None:
                return None
            d.locked = True
            self._draining = d
            self._drain_deadline = time.monotonic() + DRAIN_TIMEOUT
        d = self._draining
        if d.busy:
            if time.monotonic() > self._drain_deadline:  # a hung job beneath it would keep its subtree locked
                d.locked = False
                self._draining = None
            return None
        self._draining = None
        if d.retired:  # its last touches filled it up while draining
            d.locked = False
            return None
        return d

    def remove(self, d):
        del d.parent.children[d.name]
        self.active.remove(d)


class Directory(object):
    def __init__(self, file_names_generator, contended_op_ratio=0, parent=None, name_cache_s=0):
        self.file_names_generator = file_names_generator
        self.contended_op_ratio = contended_op_ratio
        self.name_cache_s = name_cache_s
        self.child_changed_at = 0  # a mkdir, rename_dir or rmdir of a direct subdirectory finished
        self.hot = []  # contended files, refilled by touch as names are deleted or renamed away
        self.parent = parent
        self.children = {}  # name -> Directory
        self._name = StringUtils.get_random_string_nospec(64) if parent else ''
        self.ondisk = False
        self.retired = False
        self.busy = 0  # dispatched jobs on this directory or anything beneath it that have no result yet
        self.last_active = 0
        self.locked = False  # a rename or rmdir of this directory is draining or in flight
        self.listing = 0  # lists in flight; files are not pruned meanwhile, so the list result can judge them
        self.renaming_to = set()  # destination names of renames in flight, not tracked until their result
        self.unsure_names = set()  # pruned names whose existence was unknown
        self.child_ops = 0  # mkdir, rename_dir and rmdir of a direct subdirectory in flight
        self.child_ops_done = 0  # DirTree.seq when the last of them finished
        self.had_files = False
        self.size = 0
        self.links = {}  # name -> Link; never removed
        self.files_dict = {}
        self._files = []  # files_dict's values, for O(1) random picks; File.slot is the index

    @property
    def name(self):
        return self._name

    @property
    def path(self):
        """'/a/b' relative to the mount point; '' for the root."""
        return f'{self.parent.path}/{self._name}' if self.parent else ''

    @property
    def depth(self):
        return self.parent.depth + 1 if self.parent else 0

    @property
    def blocked(self):
        """A rename of this directory or one above it is pending: nothing new may start beneath it."""
        return self.locked or (self.parent is not None and self.parent.blocked)

    def chain(self):
        """This directory and its ancestors, without the root."""
        d, chain = self, []
        while d.parent is not None:
            chain.append(d)
            d = d.parent
        return chain

    def rename(self, new_name):
        del self.parent.children[self._name]
        self._name = new_name
        self.parent.children[new_name] = self

    @property
    def known_empty(self):
        """No file was ever tracked here and no subdirectory was created."""
        return not self.had_files and not any(c.ondisk for c in self.children.values())

    @property
    def known_nonempty(self):
        """Holds a subdirectory or an exclusive file that exists. Exact only with nothing in flight beneath it; hot
        files are left out because overlapping results may have settled their existence wrongly."""
        return (any(c.ondisk for c in self.children.values()) or any(f.ondisk and not f.contended for f in self._files)
                or any(link.ondisk for link in self.links.values()))

    def add_link(self, to, absolute):
        """Track a symlink to be created here. Relative links resolve from this directory's path at the time."""
        self.had_files = True
        link = Link(StringUtils.get_random_string_nospec(64), to, absolute)
        self.links[link.name] = link
        return link

    def get_random_link(self):
        """An idle on-disk symlink in this directory, or None; prunes removed links once safe for listings/cache."""
        cutoff = clock() - self.name_cache_s if self.name_cache_s else float('inf')
        if not self.listing:
            for name in [n for n, l in self.links.items()
                         if l.ondisk is False and not l.busy and l.name_changed_at <= cutoff]:
                del self.links[name]
        links = [l for l in self.links.values() if l.ondisk and not l.busy]
        return random.choice(links) if links else None

    def rename_link(self, link, new_name):
        """Track `link` as moved to `new_name` in this directory."""
        now = clock()
        link.ondisk = False
        link.name_changed_at = now
        new_link = Link(new_name, link.to, link.absolute)
        new_link.text = link.text
        new_link.ondisk = True
        new_link.name_changed_at = now
        self.links[new_name] = new_link
        return new_link

    def link_target(self, link):
        """The mount-relative path `link` resolves to now."""
        return link.to if link.absolute else posixpath.normpath(posixpath.join(self.path, link.to))

    def _add(self, f):
        self.had_files = True
        old = self.files_dict.get(name_hash(f.name))
        if old is None:
            f.slot = len(self._files)
            self._files.append(f)
        else:  # names from a names file repeat
            f.slot = old.slot
            self._files[f.slot] = f
            if old in self.hot:  # the replaced file must stop being picked through the hot list
                self.hot.remove(old)
        self.files_dict[name_hash(f.name)] = f

    def _drop(self, f):
        if not 0 <= f.slot < len(self._files) or self._files[f.slot] is not f:
            return  # already replaced or dropped; dropping it would evict its successor
        f.leave_group(still_linked=f.ondisk is not False)
        if self.files_dict.get(name_hash(f.name)) is f:
            del self.files_dict[name_hash(f.name)]
        if f in self.hot:
            self.hot.remove(f)
        last = self._files.pop()
        if last is not f:
            self._files[f.slot] = last
            last.slot = f.slot

    def touch(self):
        new_file = File(self.file_names_generator)
        self._add(new_file)
        if self.contended_op_ratio:
            self.hot = [f for f in self.hot if not f.ns_gen]
            if len(self.hot) < HOT_FILES_PER_DIR:
                new_file.contended = True
                self.hot.append(new_file)
        return new_file.name

    def new_file(self, name):
        """Track `name` for a new hard link to be created."""
        f = File(name=name)
        self._add(f)
        return f

    def get_file_by_name(self, name):
        try:
            return self.files_dict[name_hash(name)]
        except KeyError:
            return None

    def get_random_file(self):
        """A random file that may take another operation now, or None. Must be called before any bookkeeping on the
        file: a busy pick is dropped, not retried. An idle pick whose name is gone is dropped from tracking with
        probability PRUNE_ON_PICK; otherwise it is returned, so removed names still get recreated (by write)."""
        if self.hot and random.random() < self.contended_op_ratio:
            return random.choice(self.hot)
        if not self._files:
            return None
        f = random.choice(self._files)
        if f.busy and not f.contended:
            return None
        # a stale listing may still show a name removed within name_cache_s, so it stays tracked until then
        recent = self.name_cache_s and clock() - f.name_changed_at < self.name_cache_s
        if f.gone and not f.busy and not self.listing and not recent and random.random() < PRUNE_ON_PICK:
            if not f.existence_known:
                self.unsure_names.add(f.name)
            self._drop(f)
            return None
        return f

    def rename_file(self, source_name, dest_name, data_state):
        """Track source_name as moved to dest_name; data_state is the source's data when the rename was
        dispatched."""
        source = self.files_dict[name_hash(source_name)]
        new_file = File(name=dest_name)
        new_file.set_data_state(data_state)
        self._add(new_file)
        source.ondisk = False
        return new_file


class File(object):
    def __init__(self, file_name_generator=None, name=None):
        # self._name = StringUtils.get_random_string_nospec(64)
        self._name = next(file_name_generator) if file_name_generator else name
        # Last completed write: the byte range [data_pattern_offset, data_pattern_offset + data_pattern_len)
        # is expected to hash to data_pattern_hash and to hold blocks stamped with write_id
        self.write_id = 0
        self.data_pattern_len = 0
        self.data_pattern_hash = EMPTY_HASH
        self.data_pattern_offset = 0
        self.uuid = uuid.uuid4().hex[-5:]  # Unique session ID, will be modified on each file modify action
        self.tid = 0  # incremental transaction id for each file
        self.last_actions = []
        self.ondisk = False
        self.replace_failed = False  # ondisk is None only because a rename over the name failed
        self.size = 0
        self.size_known = True  # size is exact: no failed or overlapping data mutation since it was last set
        self.ino = None  # inode seen by an exclusive operation; kept across renames
        self.mode = None  # permission bits an exclusive operation saw; kept across renames, per inode
        self.xattrs = {}  # user.pyfs_* extended attributes set on this inode; None when unknown
        self.inode = None  # Inode last seen under this name with no delete/rename racing; hot files have one too
        self.leaving = None  # the Inode a dispatched delete/rename takes away
        self.moved_away = []  # Inodes renamed away from this name: nothing sent on it later may reach them
        self.slot = None  # index in Directory._files
        self.busy = 0  # dispatched jobs involving this file that have no result yet
        self.last_active = 0  # DirTree.seq when a job involving this file was last dispatched or finished
        self.contended = False  # may take overlapping operations, which the race bookkeeping below accounts for
        # Verification bookkeeping. Updated by the controller when a request is dispatched and when its
        # response arrives, so checks never depend on client clocks.
        self.write_gen = 0  # bumped on every dispatched data mutation (write, truncate, rename_exist onto it)
        self.pending_writes = 0  # dispatched data mutations still waiting for a response
        self.write_overlap = False  # a mutation overlapped another one or failed since the file was last quiet
        self.verifiable = True  # the last-write range/hash reliably describe the data on disk
        # The file this one's inode was renamed from while mutations dispatched on that name were in flight: they
        # opened the inode before the rename and may still land here, whatever happens to this name meanwhile
        self.renamed_from = None
        self.renamed_to = None  # with a lookup cache: the file this name's inode was last renamed to
        self.group = None  # LinkGroup when the inode has more than one name
        # A delete/rename of it or a rename over it started or ended, or a write recreated it. A new name needs no
        # stamp: its file is held busy until created, so no mount looks it up before.
        self.name_changed_at = 0
        # Each delete/rename of the name starts a new incarnation. Results of operations dispatched in an older
        # incarnation, or while a removal was in flight (its order on the server is unknown), must not update it.
        self.ns_gen = 0  # bumped on every dispatched delete/rename of this name
        self.pending_removes = 0  # dispatched deletes/renames of this name still waiting for a response
        # Removing the name or renaming another file over it makes open handles stale (ESTALE, NLM4_STALE_FH)
        self.handle_gen = 0  # bumped on every dispatched operation that can invalidate handles of this name
        self.pending_handle_ops = 0

    @property
    def name(self):
        return self._name

    @name.setter
    def name(self, new_name):
        self._name = new_name

    def begin_write(self):
        if self.pending_writes or self.pending_removes:
            self.write_overlap = True
            self.size_known = False
        self.pending_writes += 1
        self.write_gen += 1
        self.verifiable = False

    def end_write(self, ok):
        self.pending_writes = max(0, self.pending_writes - 1)
        if not ok:
            self.write_overlap = True
            self.size_known = False
        if self.pending_writes == 0:
            self.verifiable = not self.write_overlap and not self.writes_in_flight()
            self.write_overlap = False

    def writes_in_flight(self):
        """Data mutations that may still land on this file's inode: its own or ones dispatched on a name it was
        renamed from. The rename chain is dropped once nothing on it is pending."""
        seen, f = set(), self
        while f is not None and f not in seen:
            if f.pending_writes:
                return True
            seen.add(f)
            f = f.renamed_from
        self.renamed_from = None
        return False

    def begin_remove(self):
        """A delete/rename of this name was dispatched. Whatever is created under the name afterwards starts
        empty; until a clean write completes in the new incarnation, its data is not verified."""
        self.ns_gen += 1
        self.replace_failed = False
        self.pending_removes += 1
        self.leaving = self.inode or Inode(None)
        self.begin_replace()
        self.write_gen += 1  # in-flight reads may see the old or the new incarnation
        if self.pending_writes:
            self.write_overlap = True
        self.verifiable = False
        self.set_data_state(EMPTY_DATA_STATE)

    def end_remove(self):
        self.pending_removes = max(0, self.pending_removes - 1)
        self.end_replace()

    def begin_replace(self):
        self.handle_gen += 1
        self.pending_handle_ops += 1
        self.name_changed_at = clock()
        if self.inode is not None:
            self.inode.tracked = False  # it may be freed now, and its number reused
            self.inode = None

    def end_replace(self):
        self.pending_handle_ops = max(0, self.pending_handle_ops - 1)
        self.name_changed_at = clock()

    def saw_inode(self, ino):
        """An operation nothing raced saw `ino`. Returns the operations that had reached it through a name it was
        renamed away from, when that could not be told before."""
        if self.inode is not None and self.inode.ino is None:
            self.inode.ino = ino
            suspects, self.inode.suspects = self.inode.suspects, []
            return [what for seen, what in suspects if seen == ino]
        if self.inode is None or self.inode.ino != ino:
            if self.inode is not None:
                self.inode.tracked = False
            self.inode = Inode(ino)
        return []

    def move_inode(self, new):
        """A rename to `new` that nothing raced has finished."""
        self.leaving.tracked = True
        new.inode = self.leaving
        self.moved_away.append(self.leaving)

    def moved_inos(self):
        return [i.ino for i in self.moved_away if i.tracked]  # untracked ones may come back: a rename in flight

    def siblings(self):
        """The other tracked names of this file's inode."""
        return [m for m in self.group.members if m is not self] if self.group else []

    def expected_nlink(self):
        if self.group is None:
            return 1
        return len(self.group.members) if self.group.nlink_known else None

    def add_link(self, new):
        """`new` is created as another name of this file's inode."""
        if self.group is None:
            self.group = LinkGroup([self])
        self.group.members.append(new)
        new.group = self.group

    def untracked_link(self, group=None):
        """The inode has (or may have) a name the tree does not track: its link count is unknown. `group` holds the
        inode's other tracked names, if this one is new to it."""
        if group is not None:
            group.members.append(self)
            self.group = group
        if self.group is None:
            self.group = LinkGroup([self])
        self.group.nlink_known = False

    def leave_group(self, still_linked=False):
        """This name no longer links the inode; with `still_linked`, it does under a name the tree stops tracking."""
        if self.group is not None:
            self.group.members.remove(self)
            self.group.nlink_known = self.group.nlink_known and not still_linked
            self.group = None

    def hand_over_links(self, new):
        """This name's inode is now known by `new` (a rename) instead."""
        new.leave_group()
        if self.group is not None:
            self.group.members[self.group.members.index(self)] = new
            new.group, self.group = self.group, None

    @property
    def gone(self):
        """The name was deleted or renamed away and nothing has recreated it."""
        return self.ns_gen > 0 and not self.ondisk

    @property
    def existence_known(self):
        """ondisk is exact: overlapping results may settle a hot file's existence wrongly, and a failed write or
        touch leaves it None (it may have created the file)."""
        return not self.contended and self.ondisk is not None

    @property
    def content_known(self):
        """A later read must return exactly the last write: exclusive, idle, on disk, with verifiable data."""
        return (not self.contended and self.ondisk is True and not self.busy and self.ns_quiet and self.verifiable
                and not self.writes_in_flight() and self.data_pattern_len > 0)

    def expected_content(self):
        return {'write_id': self.write_id, 'offset': self.data_pattern_offset, 'chunk_size': self.data_pattern_len,
                'hash': self.data_pattern_hash, 'size': self.size if self.size_known else None, 'ino': self.ino}

    @property
    def ns_quiet(self):
        return self.pending_removes == 0

    @property
    def handles_quiet(self):
        return self.pending_handle_ops == 0

    def data_state(self):
        return {'write_id': self.write_id, 'chunk_size': self.data_pattern_len,
                'hash': self.data_pattern_hash, 'offset': self.data_pattern_offset, 'size': self.size,
                'size_known': self.size_known, 'ino': self.ino, 'mode': self.mode,
                'xattrs': dict(self.xattrs) if self.xattrs is not None else None}

    def set_data_state(self, state):
        self.write_id = state['write_id']
        self.data_pattern_len = state['chunk_size']
        self.data_pattern_hash = state['hash']
        self.data_pattern_offset = state['offset']
        self.size = state['size']
        self.size_known = state['size_known']
        self.ino = state['ino']
        self.mode = state.get('mode')
        xattrs = state.get('xattrs', {})
        self.xattrs = dict(xattrs) if xattrs is not None else None


class Inode(object):
    """An inode number, `tracked` while a name known to hold it exists, so the number can't belong to a new file."""
    def __init__(self, ino):
        self.ino = ino  # None: renamed before any result told its number, learned under the new name
        self.tracked = True
        self.suspects = []  # while ino is None: (inode seen, description) of operations on names it moved from


class LinkGroup(object):
    """The tracked names of an inode with hard links. Members are exclusive (never hot) and a job on one holds them
    all, so a result describes the inode for every name: its expected data is copied to the others (sync)."""
    def __init__(self, members):
        self.members = members
        self.nlink_known = True  # every name of the inode is tracked

    def sync(self, source):
        for m in self.members:
            if m is not source:
                m.set_data_state(source.data_state())
                m.verifiable = source.verifiable


class Link(object):
    def __init__(self, name, to, absolute):
        self.name = name
        self.to = to  # relative: the link text; absolute: the target's mount-relative path (the client prefixes its mount)
        self.absolute = absolute
        self.text = None  # as written, reported by the client that created it
        self.ondisk = None  # None while creation is in flight/failed, True once created, False once removed
        self.busy = 0
        self.last_active = 0
        self.name_changed_at = 0


EMPTY_DATA_STATE = {'write_id': 0, 'chunk_size': 0, 'hash': EMPTY_HASH, 'offset': 0, 'size': 0,
                    'size_known': True, 'ino': None, 'mode': None, 'xattrs': {}}
