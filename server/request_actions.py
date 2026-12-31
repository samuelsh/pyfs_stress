"""
Request builders. Besides the fields the client needs, every request records what the controller expected at
dispatch time ('verify_exists', 'ns_gen', 'ns_quiet', 'hgen', 'handles_quiet', 'verify_data', 'wgen', 'src_state').
Response handlers compare
against this snapshot instead of timestamps, so verification does not depend on client clocks.

Files are picked with Directory.get_random_file(), which skips files that already have an operation in flight unless
they are contended (hot). For all other files the snapshot is exact; the race fields only matter for hot files.
"""
import posixpath
import random

from tree import dirtree
from utils import shell_utils

__author__ = "samuels"

OLD_DATA_READ_RATIO = 0.1  # share of reads that re-check files of retired directories
LINK_TO_FILE_RATIO = 0.7  # share of symlinks that point to a file; the others point to a directory
ABSOLUTE_LINK_RATIO = 0.5
LINK_OP_RATIO = 0.2  # share of delete/rename picks that target a symlink when the directory has one
VIA_LINK_RATIO = 0.2  # share of read/write/truncate picks that try to reach their file through a symlink


def request_action(action, logger, dir_tree, **kwargs):
    return {
        "mkdir": mkdir_request,
        "list": list_request,
        "delete": delete_request,
        "touch": touch_request,
        "stat": stat_request,
        "read": read_request,
        "write": write_request,
        "rename": rename_request,
        "rename_exist": rename_exist_request,
        "rename_dir": rename_dir_request,
        "rmdir": rmdir_request,
        "truncate": truncate_request,
        "symlink": symlink_request,
        "readlink": readlink_request,
        "link": link_request,
        "chmod": chmod_request,
        "setxattr": setxattr_request,
        "getxattr": getxattr_request,
        "listxattr": listxattr_request,
        "removexattr": removexattr_request,
    }[action](logger, dir_tree, **kwargs)


def _record_incarnation(data, f, prefix=''):
    """Record which incarnation of the name the request targets, and whether no removal was in flight."""
    data[prefix + 'ns_gen'] = f.ns_gen
    data[prefix + 'ns_quiet'] = f.ns_quiet
    _record_handles(data, f, prefix)


def _record_handles(data, f, prefix='', replaces=False):
    """Record whether no handle-invalidating operation was in flight, and the handle generation to compare against
    (taken after the request's own replacement, so only other operations count as a race)."""
    data[prefix + 'handles_quiet'] = f.handles_quiet
    if replaces:
        f.begin_replace()
    data[prefix + 'hgen'] = f.handle_gen


def _expect_file(data, f, removes=False, unsure=False):
    """Record whether f must exist when the request runs. Call before any other bookkeeping on f. An `unsure` name
    (DirTree.unsure_name) may resolve to another inode or to nothing: no expectations, and its result is handled as
    if a removal were in flight."""
    data['unsure'] = unsure
    data['verify_exists'] = f.ondisk and f.ns_quiet and not unsure
    if f.ondisk is None and f.replace_failed and f.ns_quiet and not unsure:
        data['replace_failed'] = True  # expected on disk but for a failed rename over it: ENOENT is counted
    data['ns_quiet'] = f.ns_quiet and not unsure
    data['handles_quiet'] = f.handles_quiet and not unsure
    # Nothing else touches an exclusive file while the request runs, so the inode and size it sees must match
    data['exclusive'] = bool(data['verify_exists']) and not f.contended and not f.writes_in_flight()
    data['expect_ino'] = f.ino if data['exclusive'] else None
    data['expect_size'] = f.size if data['exclusive'] and f.size_known else None
    data['expect_nlink'] = f.expected_nlink() if data['exclusive'] else None
    data['expect_mode'] = f.mode if data['exclusive'] else None
    # Renamed away before this request was sent; also checked on hot files and on names expected to be gone
    data['moved_inos'] = f.moved_inos()
    if removes:
        f.begin_remove()
    data['ns_gen'] = f.ns_gen
    data['hgen'] = f.handle_gen


def mkdir_request(logger, dir_tree, **kwargs):
    new_dir = dir_tree.new_dir()
    if new_dir is None:
        return None
    new_dir.parent.child_ops += 1
    return {'target': new_dir.path}


def list_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir()
    if not rdir:
        return None
    data['target'] = rdir.path
    data['verify_exists'] = rdir.ondisk
    data['seq'] = dir_tree.seq  # names of files active since are not judged
    data['listed_at'] = dirtree.clock()  # nor, with a lookup cache, names changed within name_cache_s before
    rdir.listing += 1
    return data


def delete_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir()
    if not rdir:
        return None
    if random.random() < LINK_OP_RATIO:
        link = rdir.get_random_link()
        if link is not None:
            return {'target': f'{rdir.path}/{link.name}', 'uuid': '', 'tid': 0,
                    'is_link': True, 'verify_exists': True}
    file_to_delete = rdir.get_random_file()
    if not file_to_delete:
        return None
    fname = file_to_delete.name
    target = f'{rdir.path}/{fname}'
    uuid = file_to_delete.uuid
    file_to_delete.tid += 1
    _expect_file(data, file_to_delete, removes=True, unsure=dir_tree.unsure_name(file_to_delete))
    data['tid'] = file_to_delete.tid
    data['target'] = target
    data['uuid'] = uuid
    return data


def touch_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir()
    if not rdir:
        return None
    fname = rdir.touch()
    target = f'{rdir.path}/{fname}'
    data['target'] = target
    data['verify_exists'] = rdir.ondisk
    _record_incarnation(data, rdir.get_file_by_name(fname))
    return data


def stat_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir()
    if not rdir:
        return None
    rfile = rdir.get_random_file()
    if not rfile:
        return None
    fname = rfile.name
    target = f'{rdir.path}/{fname}'
    uuid = rfile.uuid
    rfile.tid += 1
    _expect_file(data, rfile, unsure=dir_tree.unsure_name(rfile))
    data['tid'] = rfile.tid
    data['target'] = target
    data['uuid'] = uuid
    return data


def old_data_read(entry):
    """A read of a file that no longer changes (retired directory, or a --verify list): its data, inode and size
    must be exactly as recorded, and it must exist."""
    return {'target': entry['target'], 'run_id': entry['run_id'], 'write_id': entry['write_id'],
            'chunk_size': entry['chunk_size'], 'hash': entry['hash'], 'offset': entry['offset'], 'uuid': '',
            'tid': 0, 'old_data': True, 'exclusive': True, 'expect_ino': entry['ino'], 'expect_size': entry['size']}


def _linked_file(dir_tree, link_dir, link):
    """(path, file) that `link` resolves to if it is a tracked file whose existence is exact and that nothing is
    using, else None."""
    path = link_dir.link_target(link)
    d = dir_tree.get_dir(posixpath.dirname(path))
    f = d.get_file_by_name(posixpath.basename(path)) if d is not None else None
    if f is None or not f.existence_known or f.busy or not f.ns_quiet or d.blocked or dir_tree.unsure_name(f):
        return None
    return path, f


def _pick_data_file(dir_tree):
    """(path, file, symlink path or None) for a read, write or truncate, or None. The request's target is always the
    file itself, so its result is judged the same way whichever path the client opened."""
    d = dir_tree.get_random_dir()
    if d is None:
        return None
    if d.links and random.random() < VIA_LINK_RATIO:
        link = d.get_random_link()
        linked = _linked_file(dir_tree, d, link) if link is not None else None
        if linked is not None and linked[1].ondisk:
            return linked + (f'{d.path}/{link.name}',)
    f = d.get_random_file()
    return (f'{d.path}/{f.name}', f, None) if f else None


def read_request(logger, dir_tree, **kwargs):
    if dir_tree.archive and random.random() < OLD_DATA_READ_RATIO:
        d, name, content = random.choice(dir_tree.archive)
        if d.blocked:  # an ancestor is draining for a rename or rmdir
            return None
        return old_data_read(dict(content, target=f'{d.path}/{name}', run_id=dir_tree.run_id))
    data = {}
    pick = _pick_data_file(dir_tree)
    if pick is None:
        return None
    target, rfile, via = pick
    if via:
        data['via'] = via
    rfile.tid += 1
    unsure = dir_tree.unsure_name(rfile)
    _expect_file(data, rfile, unsure=unsure)
    data['tid'] = rfile.tid
    data['target'] = target
    data['run_id'] = dir_tree.run_id
    data['write_id'] = rfile.write_id
    data['chunk_size'] = rfile.data_pattern_len
    data['hash'] = rfile.data_pattern_hash
    data['offset'] = rfile.data_pattern_offset
    data['uuid'] = rfile.uuid
    data['verify_data'] = rfile.verifiable and not unsure
    data['wgen'] = rfile.write_gen
    return data


def write_request(logger, dir_tree, **kwargs):
    data = {}
    pick = _pick_data_file(dir_tree)
    if pick is None:
        return None
    target, wfile, via = pick
    if via:
        data['via'] = via
    wfile.tid += 1
    unsure = dir_tree.unsure_name(wfile)
    _expect_file(data, wfile, unsure=unsure)
    if unsure:
        dir_tree.stale_mutation(wfile)
    wfile.begin_write()
    data['tid'] = wfile.tid
    data['target'] = target
    data['offset'] = wfile.data_pattern_offset
    data['data_pattern_len'] = wfile.data_pattern_len
    data['run_id'] = dir_tree.run_id
    data['write_id'] = dir_tree.next_write_id()
    data['io_type'] = kwargs['io_type']
    data['uuid'] = wfile.uuid
    return data


def rename_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir()
    if not rdir:
        return None
    if random.random() < LINK_OP_RATIO:
        link = rdir.get_random_link()
        if link is not None:
            dest = shell_utils.StringUtils.get_random_string_nospec(64)
            rdir.renaming_to.add(dest)
            return {'target': f'{rdir.path}/{link.name}', 'uuid': '', 'tid': 0,
                    'rename_dest': dest, 'is_link': True, 'verify_exists': True}
    file_to_rename = rdir.get_random_file()
    if not file_to_rename:
        return None
    fname = file_to_rename.name
    target = f'{rdir.path}/{fname}'
    uuid = file_to_rename.uuid
    file_to_rename.tid += 1
    _snapshot_rename_source(data, file_to_rename, dir_tree.unsure_name(file_to_rename))
    data['tid'] = file_to_rename.tid
    data['target'] = target
    data['uuid'] = uuid
    data['rename_dest'] = shell_utils.StringUtils.get_random_string_nospec(64)
    rdir.renaming_to.add(data['rename_dest'])
    return data


def _snapshot_rename_source(data, src, unsure):
    """The renamed content is known only if the source was quiet at dispatch. 'wgen' is taken after the removal
    is recorded, so any write to the old name dispatched later invalidates it."""
    data['verify_data'] = src.verifiable and src.ns_quiet
    data['src_state'] = src.data_state()
    _expect_file(data, src, removes=True, unsure=unsure)
    data['wgen'] = src.write_gen


def rename_exist_request(logger, dir_tree, **kwargs):
    data = {}
    rdir_src = dir_tree.get_random_dir()
    rdir_dst = dir_tree.get_random_dir()
    if not rdir_src or not rdir_dst:
        return None
    src_file_to_rename = rdir_src.get_random_file()
    dst_file = rdir_dst.get_random_file()
    if not src_file_to_rename or not dst_file:
        return None
    if src_file_to_rename.group is not None and (dst_file.group is src_file_to_rename.group or dst_file.contended):
        return None  # renaming a link over another of the same inode does nothing; a hot name can't join a group
    src_fname = src_file_to_rename.name
    dst_fname = dst_file.name
    target = f'{rdir_src.path}/{src_fname}'
    data['rename_dest'] = f'{rdir_dst.path}/{dst_fname}'
    uuid = src_file_to_rename.uuid
    src_file_to_rename.tid += 1
    _snapshot_rename_source(data, src_file_to_rename, dir_tree.unsure_name(src_file_to_rename))
    data['dst_ns_gen'] = dst_file.ns_gen
    data['dst_ns_quiet'] = dst_file.ns_quiet  # the server resolves both names, so a stale cache cannot misdirect it
    _record_handles(data, dst_file, prefix='dst_', replaces=True)
    data['dst_exclusive'] = not dst_file.contended  # nothing else has it open
    data['dst_verifiable'] = dst_file.verifiable
    dst_file.moved_away = []  # this may bring one of them back
    dst_file.begin_write()
    data['tid'] = src_file_to_rename.tid
    data['target'] = target
    data['uuid'] = uuid
    data['rename_source'] = target
    return data


def rename_dir_request(logger, dir_tree, **kwargs):
    rdir = dir_tree.drained_dir()
    if not rdir:
        return None
    rdir.parent.child_ops += 1
    new_name = shell_utils.StringUtils.get_random_string_nospec(64)
    if rdir.parent is dir_tree.root:
        new_name = dir_tree.in_root(new_name)
    return {'target': rdir.path, 'new_name': new_name, 'verify_exists': rdir.ondisk}


def rmdir_request(logger, dir_tree, **kwargs):
    rdir = dir_tree.drained_dir(prefer_empty=True)
    if not rdir:
        return None
    rdir.parent.child_ops += 1
    return {'target': rdir.path, 'verify_exists': rdir.ondisk, 'verify_empty': rdir.known_empty,
            'verify_nonempty': rdir.known_nonempty}


def symlink_request(logger, dir_tree, **kwargs):
    """A link with a new name to a tracked file or directory, whatever its state: a link may dangle from the start."""
    link_dir, target_dir = dir_tree.get_random_dir(), dir_tree.get_random_dir()
    if link_dir is None or target_dir is None:
        return None
    to = target_dir.path
    if random.random() < LINK_TO_FILE_RATIO:
        f = target_dir.get_random_file()
        if f is None:
            return None
        to = f'{to}/{f.name}'
    absolute = random.random() < ABSOLUTE_LINK_RATIO
    link = link_dir.add_link(to if absolute else posixpath.relpath(to, link_dir.path), absolute)
    return {'target': f'{link_dir.path}/{link.name}', 'link_to': link.to, 'absolute': absolute,
            'verify_exists': link_dir.ondisk}


def readlink_request(logger, dir_tree, **kwargs):
    """Read a created link, which must hold its text as written, and stat through it. When it resolves to a tracked
    target with nothing in flight, the target is held ('follow_target') and must be what the link reaches: the
    directory, the file with its inode, or nothing (ENOENT) for a file that was removed or renamed away."""
    d = dir_tree.get_random_dir()
    link = d.get_random_link() if d else None
    if link is None:
        return None
    data = {'target': f'{d.path}/{link.name}', 'text': link.text, 'verify_exists': True}
    to = dir_tree.get_dir(d.link_target(link))
    if to is not None:
        if to.ondisk and not to.blocked:
            data['follow'], data['follow_target'] = 'dir', to.path
        return data
    linked = _linked_file(dir_tree, d, link)
    if linked is not None:
        data['follow_target'], f = linked
        data['follow'] = 'file' if f.ondisk else 'dangling'
        data['follow_ino'] = f.ino
    return data


def link_request(logger, dir_tree, **kwargs):
    """A new hard link, possibly in another directory, to an idle exclusive file that exists."""
    if dir_tree.name_cache_s:  # ponytail: a stale lookup may link or write another inode than the model's; off for now
        return None
    src_dir, dst_dir = dir_tree.get_random_dir(), dir_tree.get_random_dir()
    if src_dir is None or dst_dir is None:
        return None
    f = src_dir.get_random_file()
    if f is None or f.contended or f.ondisk is not True or not f.ns_quiet:
        return None
    if f.writes_in_flight():  # sent on a name it was renamed from: the new name would not know they may still land
        return None
    data = {}
    _expect_file(data, f)
    new = dst_dir.new_file(shell_utils.StringUtils.get_random_string_nospec(64))
    data['target'] = f'{src_dir.path}/{f.name}'
    data['link_dest'] = f'{dst_dir.path}/{new.name}'
    return data


# Modes a chmod may set: the owner keeps read+write, so later operations still open the file. Group/other
# bits vary; setuid/setgid/sticky are left out (a non-root owner cannot set them all, writes clear some)
CHMOD_MODES = [0o600, 0o602, 0o640, 0o644, 0o660, 0o664, 0o666, 0o700, 0o720, 0o740, 0o744, 0o755, 0o760,
               0o770, 0o777]


def chmod_request(logger, dir_tree, **kwargs):
    """Set the mode of an idle exclusive file that exists. A name changed within the cache window is not
    touched: through a stale lookup the chmod would land on the inode the name used to have."""
    d = dir_tree.get_random_dir()
    if d is None:
        return None
    f = d.get_random_file()
    if f is None or f.contended or f.ondisk is not True or not f.ns_quiet or dir_tree.unsure_name(f):
        return None
    data = {}
    _expect_file(data, f)
    choices = [m for m in CHMOD_MODES if m != f.mode]
    data['target'] = f'{d.path}/{f.name}'
    data['new_mode'] = random.choice(choices)
    return data


XATTR_NAMES = tuple(f'user.pyfs_{i}' for i in range(4))


def _pick_xattr_file(dir_tree):
    """(directory, file) for an xattr operation on an idle exclusive file, or (None, None)."""
    if not dir_tree.xattrs_supported:
        return None, None
    d = dir_tree.get_random_dir()
    if d is None:
        return None, None
    f = d.get_random_file()
    if f is None or f.contended or f.ondisk is not True or not f.ns_quiet or dir_tree.unsure_name(f):
        return None, None
    return d, f


def setxattr_request(logger, dir_tree, **kwargs):
    d, f = _pick_xattr_file(dir_tree)
    if f is None:
        return None
    data = {}
    _expect_file(data, f)
    data['target'] = f'{d.path}/{f.name}'
    data['attr'] = random.choice(XATTR_NAMES)
    data['value'] = f'{random.getrandbits(64):016x}'
    return data


def getxattr_request(logger, dir_tree, **kwargs):
    d, f = _pick_xattr_file(dir_tree)
    if f is None or not f.xattrs:
        return None
    attr = random.choice(list(f.xattrs))
    data = {}
    _expect_file(data, f)
    data['target'] = f'{d.path}/{f.name}'
    data['attr'] = attr
    data['expect_value'] = f.xattrs[attr]
    return data


def listxattr_request(logger, dir_tree, **kwargs):
    d, f = _pick_xattr_file(dir_tree)
    if f is None or f.xattrs is None:
        return None
    data = {}
    _expect_file(data, f)
    data['target'] = f'{d.path}/{f.name}'
    data['expect_attrs'] = sorted(f.xattrs)
    return data


def removexattr_request(logger, dir_tree, **kwargs):
    d, f = _pick_xattr_file(dir_tree)
    if f is None or not f.xattrs:
        return None
    data = {}
    _expect_file(data, f)
    data['target'] = f'{d.path}/{f.name}'
    data['attr'] = random.choice(list(f.xattrs))
    return data


def truncate_request(logger, dir_tree, **kwargs):
    data = {}
    pick = _pick_data_file(dir_tree)
    if pick is None:
        return None
    target, file_to_truncate, via = pick
    if via:
        data['via'] = via
    uuid = file_to_truncate.uuid
    file_to_truncate.tid += 1
    unsure = dir_tree.unsure_name(file_to_truncate)
    _expect_file(data, file_to_truncate, unsure=unsure)
    if unsure:
        dir_tree.stale_mutation(file_to_truncate)
    # Truncate keeps the recorded range, so it can't make unknown data known
    data['verify_data'] = file_to_truncate.verifiable
    file_to_truncate.begin_write()
    data['tid'] = file_to_truncate.tid
    data['target'] = target
    data['uuid'] = uuid
    return data
