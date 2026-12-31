"""
Response action methods which will be called on arrived client message.

Every handler receives the client message and the original request data that was dispatched for it. Handlers return
True when they detect a critical (unexpected) error -- used by strict mode and the end-of-run summary.
"""
import errno
import posixpath
import uuid

from config import error_codes, MAX_FILES_PER_DIR
from tree import dirtree
from tree.dirtree import EMPTY_HASH

__author__ = "samuels"

def _lookup(dir_tree, target):
    """'/<dir path>/<file>' -> (directory, file); either is None when it is no longer tracked."""
    dir_path, file_name = posixpath.split(target)
    directory = dir_tree.get_dir(dir_path)
    if directory is None:
        return None, None
    return directory, directory.get_file_by_name(file_name)


def _named_files(request):
    """Paths of the files or directories a request names (a plain rename's 'rename_dest' is a bare name)."""
    paths = [request['target']]
    if 'rename_source' in request:
        paths.append(request['rename_dest'])
    if 'link_dest' in request:
        paths.append(request['link_dest'])
    return paths


def involved(dir_tree, request):
    """Tracked files and directories a request holds busy: the files it operates on (a rename over an existing file
    involves both) and every directory on their paths, so a directory is only renamed with nothing in flight
    beneath it."""
    if request.get('old_data'):  # in a retired directory, whose active ancestors may still get renamed
        directory = dir_tree.get_dir(posixpath.dirname(request['target']), retired=True)
        return directory.chain() if directory is not None else []
    held = []
    # a readlink holds what its link resolves to, a data operation the symlink it goes through
    for target in _named_files(request) + [request[k] for k in ('follow_target', 'via') if k in request]:
        directory = dir_tree.get_dir(target)
        if directory is None:
            directory, f = _lookup(dir_tree, target)
            if f is not None:
                held.append(f)
                held.extend(f.siblings())  # one job at a time on a hard-linked inode, whichever name it uses
            elif directory is not None:
                link = directory.links.get(posixpath.basename(target))
                if link is not None:
                    held.append(link)
        if directory is not None:
            held.extend(directory.chain())
    return held


def generic_error_handler(logger, incoming_message):
    """Log an unexpected error. Returns True to signal a critical failure."""
    logger.error(
        f"Operation {incoming_message['action']} FAILED UNEXPECTEDLY on {incoming_message['target']} "
        f"(mount {incoming_message.get('mount_point')}) due to {incoming_message['error_message']} "
        f"[error_code={incoming_message['error_code']}]")
    return True


def _tolerate(logger, incoming_message, dir_tree, what):
    """Let a suspicious result through, but count it and warn: its cause is not known, so it may be a defect."""
    dir_tree.tolerated[what] += 1
    logger.warning(f"Tolerated: {what}: {incoming_message['action']} of {incoming_message['target']} "
                   f"(mount {incoming_message.get('mount_point')})")
    return False


def _same_incarnation(f, request, prefix=''):
    """True if the request was dispatched in f's current incarnation with no removal in flight, so its result
    describes the name as it is now."""
    return bool(request.get(prefix + 'ns_quiet')) and request.get(prefix + 'ns_gen') == f.ns_gen


REMOVING_ACTIONS = ('delete', 'rename', 'rename_exist')
DIR_ACTIONS = ('rename_dir', 'rmdir')  # run on a locked directory with nothing in flight beneath it


def response_action(logger, incoming_message, dir_tree, request):
    """Process a client response message. Returns True if a critical (unexpected) error was detected."""
    action = incoming_message['action']
    locked_dir = dir_tree.get_dir(request['target']) if action in DIR_ACTIONS else None
    if incoming_message['result'] == 'success':
        critical = _check_observed(logger, incoming_message, dir_tree, request)
        critical = SUCCESS_HANDLERS[action](logger, incoming_message, dir_tree, request) or critical
    else:
        critical = handle_failure(logger, incoming_message, dir_tree, request)
    if locked_dir is not None:
        locked_dir.locked = False
    if action == 'mkdir':
        dir_tree.mkdir_finished(request['target'])
    if action in ('mkdir',) + DIR_ACTIONS:
        parent = dir_tree.get_dir(posixpath.dirname(request['target']))
        if parent is not None:
            parent.child_ops -= 1
            parent.child_ops_done = dir_tree.seq
            parent.child_changed_at = dirtree.clock()
    if action == 'list':
        listed_dir = dir_tree.get_dir(request['target'])
        if listed_dir is not None:
            listed_dir.listing -= 1
    if action == 'rename':
        renamed_in = dir_tree.get_dir(posixpath.dirname(request['target']))
        if renamed_in is not None:
            renamed_in.renaming_to.discard(request['rename_dest'])
    if action in REMOVING_ACTIONS:
        _, source = _lookup(dir_tree, request['target'])
        if source is not None:
            source.end_remove()
    if action == 'rename_exist':
        _, dest = _lookup(dir_tree, request['rename_dest'])
        if dest is not None:
            dest.end_replace()
    for path in _named_files(request):
        _, f = _lookup(dir_tree, path)
        if f is not None and f.group is not None:
            f.group.sync(f)
    if request.get('via'):
        if incoming_message['result'] == 'success':
            dir_tree.link_checks[f'{action} via'] += 1
        if critical:
            logger.error(f"The {action} of {request['target']} above went through symlink {request['via']}")
    return bool(critical)


SIZE_CHECKED = ('read', 'write', 'truncate')  # see the size at open, which NFS close-to-open makes fresh


def _check_observed(logger, incoming_message, dir_tree, request):
    """The inode, size and link count an operation on an exclusive file saw before acting must be what earlier
    operations on any mount established; then inode and size are adopted, so values left unknown are learned again.
    A bare stat may see attributes cached for up to acregmax, so it only checks the inode (and its mode is
    not adopted either)."""
    seen = incoming_message['data']
    if 'ino' not in seen:
        return False
    action = incoming_message['action']
    _, f = _lookup(dir_tree, request['target'])
    if f is not None and dir_tree.check_ino and request.get('moved_inos') and not dir_tree.name_cache_s \
            and not request.get('ns_quiet'):  # a removal in flight makes the name uncertain
        if seen['ino'] in request['moved_inos'] and seen['ino'] in f.moved_inos():
            _tolerate(logger, incoming_message, dir_tree, 'renamed-away inode reached with a removal in flight')
    elif f is not None and dir_tree.check_ino and request.get('moved_inos') and not dir_tree.name_cache_s:
        # not with a lookup cache: a cached lookup may be old
        dir_tree.observed_checks['renamed away'] += 1
        what = (f"{action} of {request['target']} (mount {incoming_message.get('mount_point')}) reached inode "
                f"{seen['ino']}, which was renamed away from that name before the {action} was sent")
        if seen['ino'] in request['moved_inos'] and seen['ino'] in f.moved_inos():
            logger.error(what)
            return True
        if not _handles_raced(dir_tree, request):
            for inode in f.moved_away:
                if inode.ino is None:
                    inode.suspects.append((seen['ino'], what))
    critical = False
    if dir_tree.check_ino and 'hgen' in request and not _handles_raced(dir_tree, request):
        for what in f.saw_inode(seen['ino']):
            logger.error(f"Earlier {what}")
            critical = True
    if not request.get('exclusive'):
        return critical
    # With check_ino off (SMB noserverino) the inode number is invented by the client's mount and the link
    # count is that mount's stale view of it; the size, from the same fstat, still has to match. With
    # check_mode off (SMB) the mode bits are synthesized by the CIFS client, so they are not compared
    checks = [('inode', seen['ino'], request['expect_ino'])] if dir_tree.check_ino else []
    if action in SIZE_CHECKED:
        checks.append(('size', seen['seen_size'], request['expect_size']))
        if dir_tree.check_ino:
            nlink = request.get('expect_nlink')
            checks.append(('nlink' if nlink == 1 else 'shared nlink', seen['nlink'], nlink))
        if dir_tree.check_mode:
            checks.append(('mode', seen['mode'], request.get('expect_mode')))
    for what, got, expected in checks:
        if expected is None:
            continue
        dir_tree.observed_checks[what] += 1
        if got != expected:
            logger.error(f"{action} of {request['target']} (mount {incoming_message.get('mount_point')}) saw {what} "
                         f"{got}, expected {expected}")
            critical = True
    if f is not None and _same_incarnation(f, request):
        f.ino = seen['ino']
        if action in SIZE_CHECKED:
            f.size, f.size_known, f.mode = seen['seen_size'], True, seen['mode']
    return critical


def mkdir_success(logger, incoming_message, dir_tree, request):
    syncdir = dir_tree.get_dir(request['target'])
    if syncdir is None:
        logger.debug(f"Directory {request['target']} is no longer tracked, dropping mkdir result")
        return False
    syncdir.size = int(incoming_message['data']['dirsize'])
    dir_tree.activate(syncdir)
    logger.debug(f"Directory {request['target']} was created")
    return False


def touch_success(logger, incoming_message, dir_tree, request):
    logger.debug(f"Successful touch arrived {request['target']}")
    syncdir, f = _lookup(dir_tree, request['target'])
    if syncdir is None:
        logger.debug(f"Directory of {request['target']} is no longer tracked, dropping touch")
        return False
    if f is None:
        logger.warning(f"Touched file {request['target']} is not tracked, ignoring")
        return False
    syncdir.size += 1
    if not _same_incarnation(f, request):
        logger.debug(f"Touch of {request['target']} raced a delete/rename, existence unknown")
        return False
    f.ondisk = True
    f.uuid = uuid.uuid4().hex[-5:]  # Unique session ID, will be modified on each file modify action
    logger.debug(f"File {request['target']} is synced. Directory holds {syncdir.size} files")
    if syncdir.size > MAX_FILES_PER_DIR:
        dir_tree.retire(syncdir)
        logger.debug(f"Directory {syncdir.path} reached its size limit and was removed from active dirs list")
    return False


def list_success(logger, incoming_message, dir_tree, request):
    """Compare the listed names with every tracked file whose existence is known and that had no job in flight
    while the list could have run, and the listed subdirectories with the tracked ones unless one was created,
    renamed or removed meanwhile. '.nfs*' are NFS silly renames of open files. With a lookup cache the listing may
    be up to name_cache_s old, so names changed within that window before it are not judged either."""
    d = dir_tree.get_dir(request['target'])
    if d is None:
        return False
    cutoff = request['listed_at'] - dir_tree.name_cache_s if dir_tree.name_cache_s else float('inf')
    listed = {n for n in incoming_message['data']['names'] if not n.startswith('.nfs')}
    listed_dirs = set(incoming_message['data']['dirs'])
    if not dir_tree.check_ino:
        # SMB: a listing can report a file as a directory and a directory as a file (simultaneous listings of
        # one directory on several mounts disagreed only in the types, while lookups saw the right ones), so
        # only the names are judged here, not which kind each name is; other operations still verify types
        listed |= listed_dirs
        listed_dirs = set(listed)
    missing, unexpected = [], []
    for f in d._files:
        present = f.name in listed
        listed.discard(f.name)
        if not f.existence_known or f.busy or f.last_active > request['seq'] or f.name_changed_at > cutoff:
            continue
        dir_tree.listed_names_checked += 1
        if f.ondisk and not present:
            missing.append(f.name)
        elif present and not f.ondisk:
            unexpected.append(f.name)
    for link in d.links.values():
        present = link.name in listed
        listed.discard(link.name)  # a link whose creation failed or is in flight may be listed or not
        if link.ondisk is None or link.busy or link.last_active > request['seq'] or link.name_changed_at > cutoff:
            continue
        dir_tree.listed_names_checked += 1
        if link.ondisk and not present:
            missing.append(link.name)
        elif present and not link.ondisk:
            unexpected.append(link.name)
    # Untracked names are judged only with the subdirectories below: a subdirectory renamed while the scan ran can
    # be reported as a name (its stat then fails), and no longer exists under that name in the model
    if not d.child_ops and d.child_ops_done <= request['seq'] and d.child_changed_at <= cutoff:
        expected_dirs = {name for name, c in d.children.items() if c.ondisk}
        # never tracked here, or pruned once removed; tracked directories are in listed only when types are off
        unexpected += sorted(listed - expected_dirs - d.unsure_names - d.renaming_to)
        dir_tree.listed_names_checked += len(expected_dirs | listed_dirs)
        missing += [n + '/' for n in sorted(expected_dirs - listed_dirs)]
        if dir_tree.check_ino:  # with types off, untracked names above already cover the listed directories
            unexpected += [n + '/' for n in sorted(listed_dirs - expected_dirs)]
    if not missing and not unexpected:
        return False
    logger.error(f"Listing of {request['target']} (mount {incoming_message.get('mount_point')}) differs: "
                 f"{len(missing)} missing, e.g. {missing[:3]}; {len(unexpected)} unexpected, e.g. {unexpected[:3]}")
    return True


def stat_success(logger, incoming_message, dir_tree, request):
    return False


def _check_scrub(logger, incoming_message, dir_tree, request):
    """A region outside the read's range holds only zeros and intact or cut stamps of the file's run (checked by the
    client), from writes already issued. Data never goes back to an unwritten state, so whatever else ran on the
    file meanwhile, anything else is corruption."""
    scrub = incoming_message['data'].get('scrub')
    if scrub is None:
        return False
    dir_tree.scrub_checks.update(regions=1, with_data=bool(scrub['stamps']), stamps=scrub['stamps'])
    bad = scrub.get('bad')
    if bad is None and request['run_id'] == dir_tree.run_id and scrub['max_write'] > dir_tree.last_write_id:
        bad = {'max_write': scrub['max_write'], 'last_issued': dir_tree.last_write_id}
    if bad is None:
        return False
    logger.error(f"Scrub of {request['target']} at {scrub['at']} (mount {incoming_message.get('mount_point')}) "
                 f"found {bad}")
    return True


def read_success(logger, incoming_message, dir_tree, request):
    return (_check_scrub(logger, incoming_message, dir_tree, request)
            | _check_read_data(logger, incoming_message, dir_tree, request))


def _check_read_data(logger, incoming_message, dir_tree, request):
    if request.get('old_data'):
        dir_tree.old_data_checked += 1
    else:
        _, rfile = _lookup(dir_tree, request['target'])
        if rfile is None or not request.get('verify_data') or rfile.write_gen != request['wgen']:
            logger.debug(f"Read of {request['target']} overlapped a data mutation, not verifying")
            dir_tree.read_checks['skipped'] += 1
            return False
    dir_tree.read_checks['verified' if request['chunk_size'] else 'verified_empty'] += 1
    if incoming_message['data']['hash'] != request['hash']:
        logger.error(
            f"Hash mismatch on Read! File {request['target']} "
            f"expected hash: {request['hash']} "
            f"incoming hash: {incoming_message['data']['hash']} "
            f"offset: {request['offset']} "
            f"chunk size: {request['chunk_size']} "
            f"expected write: {request['write_id']} "
            f"first bad block: {incoming_message['data'].get('bad_block')} "
            f"mount: {incoming_message.get('mount_point')}")
        return True
    return False


def write_success(logger, incoming_message, dir_tree, request):
    _, wfile = _lookup(dir_tree, request['target'])
    if wfile is None:
        logger.debug(f"File {request['target']} is no longer tracked, skipping write result")
        return False
    if not _same_incarnation(wfile, request):
        logger.debug(f"Write to {request['target']} raced a delete/rename, data unknown")
        wfile.end_write(False)
        if request.get('unsure') and not wfile.ondisk:  # created the name, or wrote the inode it had before
            wfile.ondisk, wfile.name_changed_at = None, dirtree.clock()
        return False
    data = incoming_message['data']
    # Write creates the file when it does not exist yet, e.g. when it arrives before touch
    if not wfile.ondisk:
        wfile.name_changed_at = dirtree.clock()
    wfile.ondisk = True
    wfile.write_id = request['write_id']
    wfile.data_pattern_len = data['chunk_size']
    wfile.data_pattern_hash = data['hash']
    wfile.data_pattern_offset = data['offset']
    wfile.size = max(wfile.size, wfile.data_pattern_offset + wfile.data_pattern_len)
    wfile.end_write(True)
    logger.debug(f"Write to file {request['target']} at {wfile.data_pattern_offset}")
    return False


def truncate_success(logger, incoming_message, dir_tree, request):
    _, wfile = _lookup(dir_tree, request['target'])
    if wfile is None:
        return False
    if not _same_incarnation(wfile, request):
        wfile.end_write(False)
        return False
    wfile.size = incoming_message['data']['size']
    if wfile.data_pattern_offset + wfile.data_pattern_len > wfile.size:
        wfile.data_pattern_offset = wfile.size
        wfile.data_pattern_len = 0
        wfile.data_pattern_hash = EMPTY_HASH
    exact = not wfile.write_overlap  # an overlapping mutation may land before or after it on the server
    wfile.end_write(bool(request.get('verify_data')))
    wfile.size_known = exact and not wfile.writes_in_flight()
    logger.debug(f"Truncating file {request['target']} to {wfile.size} bytes")
    return False


def delete_success(logger, incoming_message, dir_tree, request):
    if request.get('is_link'):
        link = _lookup_link(dir_tree, request['target'])
        if link is not None:
            link.ondisk = False
            link.name_changed_at = dirtree.clock()
            logger.debug(f"Symlink {request['target']} is removed from disk")
        return False
    _, rfile = _lookup(dir_tree, request['target'])
    if rfile is not None:
        rfile.ondisk = False
        rfile.leave_group()
        logger.debug(f"File {request['target']} is removed from disk")
    return False


def rename_success(logger, incoming_message, dir_tree, request):
    if request.get('is_link'):
        rename_dir = dir_tree.get_dir(posixpath.dirname(request['target']))
        link = rename_dir.links.get(posixpath.basename(request['target'])) if rename_dir is not None else None
        if link is not None:
            new_link = rename_dir.rename_link(link, incoming_message['data']['rename_dest'])
            new_link.last_active = dir_tree.seq
            logger.debug(f"Symlink {request['target']} is renamed to {new_link.name}")
        return False
    rename_dir, rfile = _lookup(dir_tree, request['target'])
    if rfile is None:
        logger.debug(f"File {request['target']} is no longer tracked, skipping rename result")
        return False
    new_file = rename_dir.rename_file(rfile.name, incoming_message['data']['rename_dest'], request['src_state'])
    new_file.ondisk = True
    rfile.hand_over_links(new_file)
    if not _handles_raced(dir_tree, request):
        rfile.move_inode(new_file)
    new_file.last_active = dir_tree.seq  # a list in flight may have run before the rename
    # Content is unchanged by rename, unless a write to the old name was in flight at dispatch or dispatched since
    new_file.verifiable = bool(request.get('verify_data')) and rfile.write_gen == request['wgen']
    if rfile.writes_in_flight():
        new_file.renamed_from = rfile
    if dir_tree.name_cache_s:
        rfile.renamed_to = new_file
    if rfile.contended:  # overlapping results may have settled its inode, size, mode and xattrs wrongly
        new_file.ino, new_file.mode, new_file.size_known, new_file.xattrs = None, None, False, None
    logger.debug(f"File {request['target']} is renamed to {new_file.name}")
    return False


def rename_exist_success(logger, incoming_message, dir_tree, request):
    _, src_file = _lookup(dir_tree, request['rename_source'])
    _, dst_file = _lookup(dir_tree, request['rename_dest'])
    src_ok = False
    if src_file is not None:
        src_file.ondisk = False
        src_ok = bool(request.get('verify_data')) and src_file.write_gen == request['wgen']
    if dst_file is None:
        if src_file is not None:
            src_file.leave_group(still_linked=True)
        logger.debug(f"Destination {request['rename_dest']} is no longer tracked, skipping")
        return False
    if src_file is not None:
        src_file.hand_over_links(dst_file)
    else:
        dst_file.leave_group()
        dst_file.untracked_link(dir_tree.retired_links.pop(request['rename_source'], None))
    if src_file is not None and src_file.writes_in_flight():
        dst_file.renamed_from = src_file
    if src_file is not None and not _stale_handle_raced(dir_tree, request):
        src_file.move_inode(dst_file)
    if src_file is not None and dir_tree.name_cache_s:
        src_file.renamed_to = dst_file
    if not _same_incarnation(dst_file, request, prefix='dst_'):
        dst_file.end_write(False)
        dst_file.ino, dst_file.mode, dst_file.size_known, dst_file.xattrs = None, None, False, None
        return False
    dst_file.set_data_state(request['src_state'])
    if src_file is None or src_file.contended:
        dst_file.ino, dst_file.mode, dst_file.size_known, dst_file.xattrs = None, None, False, None
    dst_file.ondisk = True
    dst_file.end_write(src_ok)
    logger.debug(f"File {request['rename_source']} is moved over {request['rename_dest']}")
    return False


def rename_dir_success(logger, incoming_message, dir_tree, request):
    """Nothing beneath the directory was in flight, so every file under it is expected at the new path as it was."""
    rdir = dir_tree.get_dir(request['target'])
    if rdir is None:
        return False
    rdir.rename(request['new_name'])
    logger.debug(f"Directory {request['target']} is renamed to {rdir.path}")
    return False


def _lookup_link(dir_tree, target):
    directory = dir_tree.get_dir(posixpath.dirname(target))
    return directory.links.get(posixpath.basename(target)) if directory is not None else None


def symlink_success(logger, incoming_message, dir_tree, request):
    link = _lookup_link(dir_tree, request['target'])
    if link is not None:
        link.ondisk, link.text = True, incoming_message['data']['text']
        link.last_active, link.name_changed_at = dir_tree.seq, dirtree.clock()
    return False


def readlink_success(logger, incoming_message, dir_tree, request):
    data = incoming_message['data']
    mount = incoming_message.get('mount_point')
    dir_tree.link_checks['text'] += 1
    critical = False
    if data['text'] != request['text']:
        logger.error(f"readlink of {request['target']} (mount {mount}) returned {data['text']!r}, "
                     f"written as {request['text']!r}")
        critical = True
    expected = request.get('follow')
    if expected is None:
        return critical
    dir_tree.link_checks[expected] += 1
    if 'follow_errno' in data:
        got = 'dangling' if data['follow_errno'] == errno.ENOENT else f"errno {data['follow_errno']}"
    else:
        got = 'dir' if data['follow_dir'] else 'file'
    if dir_tree.check_ino and got == 'file' and request['follow_ino'] not in (None, data['follow_ino']):
        got = f"inode {data['follow_ino']}, expected {request['follow_ino']}"
    if got != expected:
        logger.error(f"Symlink {request['target']} (mount {mount}) to {request['follow_target']} resolved to {got}, "
                     f"expected {expected}")
        critical = True
    return critical


def link_success(logger, incoming_message, dir_tree, request):
    """The new name shares the source's inode; response_action then copies the source's expected state to it."""
    _, src = _lookup(dir_tree, request['target'])
    _, new = _lookup(dir_tree, request['link_dest'])
    if new is None:  # its directory retired meanwhile
        if src is not None:
            src.untracked_link()
        return False
    new.ondisk = True
    if src is None:
        new.untracked_link(dir_tree.retired_links.pop(request['target'], None))
        new.verifiable, new.size_known = False, False
    else:
        src.add_link(new)
    return False


def _apply_to_inode(dir_tree, request, update):
    """Apply `update(f)` to the request's target file if still in the same incarnation, or fall back to every
    tracked file of the expected inode (anchored by dispatch generation) if the name no longer resolves."""
    _, f = _lookup(dir_tree, request['target'])
    if f is not None and _same_incarnation(f, request):
        update(f)
    elif request.get('expect_ino') is not None:
        tracked = dir_tree.files_by_inode(request['expect_ino'])
        if any(t.ns_gen == request.get('ns_gen') for t in tracked):
            for t in tracked:
                update(t)
                for sibling in t.siblings():
                    update(sibling)


def chmod_success(logger, incoming_message, dir_tree, request):
    got = incoming_message['data']['mode']
    critical = False
    if dir_tree.check_mode and got != request['new_mode']:
        logger.error(f"chmod of {request['target']} (mount {incoming_message.get('mount_point')}) set mode "
                     f"{got:04o}, expected {request['new_mode']:04o}")
        critical = True
    _apply_to_inode(dir_tree, request, lambda f: setattr(f, 'mode', got))
    return critical


def _set_xattr_on(f, attr, value):
    if f.xattrs is None:
        f.xattrs = {}
    f.xattrs[attr] = value


def _remove_xattr_on(f, attr):
    if f.xattrs is not None:
        f.xattrs.pop(attr, None)


def setxattr_success(logger, incoming_message, dir_tree, request):
    attr, value = request['attr'], request['value']
    _apply_to_inode(dir_tree, request, lambda f: _set_xattr_on(f, attr, value))
    return False


def removexattr_success(logger, incoming_message, dir_tree, request):
    attr = request['attr']
    _apply_to_inode(dir_tree, request, lambda f: _remove_xattr_on(f, attr))
    return False


def getxattr_success(logger, incoming_message, dir_tree, request):
    if not request.get('exclusive'):
        return False
    dir_tree.observed_checks['xattr'] += 1
    got = incoming_message['data']['value']
    if got != request['expect_value']:
        logger.error(f"getxattr {request['attr']} of {request['target']} "
                     f"(mount {incoming_message.get('mount_point')}) saw {got!r}, expected {request['expect_value']!r}")
        return True
    return False


def listxattr_success(logger, incoming_message, dir_tree, request):
    if not request.get('exclusive'):
        return False
    dir_tree.observed_checks['xattr'] += 1
    got = incoming_message['data']['attrs']
    if got != request['expect_attrs']:
        logger.error(f"listxattr of {request['target']} (mount {incoming_message.get('mount_point')}) saw {got}, "
                     f"expected {request['expect_attrs']}")
        return True
    return False


def rmdir_success(logger, incoming_message, dir_tree, request):
    rdir = dir_tree.get_dir(request['target'])
    if rdir is not None:
        dir_tree.remove(rdir)
    if request.get('verify_nonempty'):
        logger.error(f"Result Verify FAILED: rmdir removed {request['target']}, which held a file or directory")
        return True
    logger.debug(f"Directory {request['target']} is removed")
    return False


SUCCESS_HANDLERS = {
    'mkdir': mkdir_success,
    'touch': touch_success,
    'list': list_success,
    'stat': stat_success,
    'read': read_success,
    'write': write_success,
    'delete': delete_success,
    'rename': rename_success,
    'rename_exist': rename_exist_success,
    'rename_dir': rename_dir_success,
    'rmdir': rmdir_success,
    'truncate': truncate_success,
    'symlink': symlink_success,
    'readlink': readlink_success,
    'link': link_success,
    'chmod': chmod_success,
    'setxattr': setxattr_success,
    'getxattr': getxattr_success,
    'listxattr': listxattr_success,
    'removexattr': removexattr_success,
}

XATTR_ACTIONS = ('setxattr', 'getxattr', 'listxattr', 'removexattr')

BENIGN_ERRORS = {
    'mkdir':        {error_codes.NO_TARGET, errno.EEXIST},
    'touch':        {error_codes.NO_TARGET, errno.EEXIST, error_codes.MAX_DIR_SIZE},
    'list':         {error_codes.NO_TARGET, errno.EEXIST},
    'stat':         {error_codes.NO_TARGET, errno.EEXIST},
    'read':         {error_codes.NO_TARGET, errno.EEXIST, error_codes.ZERO_SIZE, error_codes.LOCK_CONTENTION},
    'write':        {error_codes.NO_TARGET, errno.EEXIST, error_codes.LOCK_CONTENTION},
    'delete':       {error_codes.NO_TARGET, errno.EEXIST},
    'rename':       {error_codes.NO_TARGET, errno.EEXIST},
    'rename_exist': {error_codes.NO_TARGET, errno.EEXIST, error_codes.SAMEFILE},
    'rename_dir':   set(),
    'rmdir':        set(),
    'truncate':     {error_codes.NO_TARGET, errno.EEXIST},
    'symlink':      set(),
    'readlink':     set(),
    'link':         set(),
    'chmod':        {error_codes.NO_TARGET},
    'setxattr':     {error_codes.NO_TARGET, error_codes.UNSUPPORTED},
    'getxattr':     {error_codes.NO_TARGET, error_codes.UNSUPPORTED},
    'listxattr':    {error_codes.NO_TARGET, error_codes.UNSUPPORTED},
    'removexattr':  {error_codes.NO_TARGET, error_codes.UNSUPPORTED},
}

# Expected only when a delete/rename of the file, or a rename over it, raced the operation (RFC 1813: NFS3ERR_STALE
# and NLM4_STALE_FH mean the file was removed). Otherwise the server invalidated a handle it should not have.
# EIO: NFSv4.2 reads whose byte-range lock the client lost ("NFS: <server>: lost 1 locks" in its kernel log); why it
# was lost is not known.
STALE_HANDLE_ERRORS = {errno.ESTALE, errno.EIO, error_codes.UNLOCK_FAILED}


def _settle_failed_mutation(action, dir_tree, request):
    """A failed write or truncate may have partially applied, so the file can't be verified until the next clean
    write. A failed rename changes nothing, so a destination nothing else touched is left as it was."""
    if action in ('write', 'truncate'):
        _, f = _lookup(dir_tree, request['target'])
    elif action == 'rename_exist':
        _, f = _lookup(dir_tree, request['rename_dest'])
        if f is not None and request.get('dst_exclusive'):
            f.end_write(True)
            f.verifiable = f.verifiable and request['dst_verifiable']
            return
    else:
        return
    if f is not None:
        f.end_write(False)


def _check_enoent(logger, incoming_message, dir_tree, request):
    action = incoming_message['action']
    if action in ('list',) + DIR_ACTIONS:
        node, f = dir_tree.get_dir(request['target']), None
    else:
        node, f = _lookup(dir_tree, request['target'])
    if node is None:
        logger.debug(f"Result verify OK: directory of {request['target']} is no longer tracked")
        return False
    # Directories are only renamed or removed with nothing in flight beneath them, so ENOENT on a synced directory
    # is always unexpected. touch and symlink create the name, so their ENOENT is about the directory too; symlinks
    # are held exclusive per link, so ENOENT on readlink or a link delete/rename is unexpected.
    if action in ('list', 'touch', 'symlink', 'readlink') + DIR_ACTIONS or request.get('is_link'):
        if request.get('verify_exists'):
            logger.error(f"Result Verify FAILED: {action} got ENOENT on {request['target']}, "
                         f"but the directory is on disk")
            return True
        return False
    if f is None:
        return False
    # A rename over an open file is not atomic on Linux NFS clients: the target is silly-renamed first, so other
    # mounts can briefly miss the name (tools/rename_atomicity.py --hold)
    if request.get('verify_exists') and f.ns_gen == request['ns_gen'] and not _handles_raced(dir_tree, request):
        logger.error(f"Result Verify FAILED: {action} got ENOENT on {request['target']}, "
                     f"which is on disk and was not deleted, renamed or renamed over. Invalidating")
        f.ondisk = False
        return True
    if request.get('replace_failed') and f.ns_gen == request['ns_gen'] and not _handles_raced(dir_tree, request):
        return _tolerate(logger, incoming_message, dir_tree, 'ENOENT after a failed rename over the name')
    logger.debug(f"Result verify OK: {request['target']} was not expected on disk")
    return False


def _handles_raced(dir_tree, request, target_key='target', prefix=''):
    """True if a handle-invalidating operation on the file was in flight at dispatch or was dispatched since."""
    if prefix + 'hgen' not in request:
        return False
    _, f = _lookup(dir_tree, request[target_key])
    return f is None or not request.get(prefix + 'handles_quiet') or request[prefix + 'hgen'] != f.handle_gen


def _stale_handle_raced(dir_tree, request):
    if _handles_raced(dir_tree, request):
        return True
    return 'rename_dest' in request and _handles_raced(dir_tree, request, 'rename_dest', 'dst_')


def handle_failure(logger, incoming_message, dir_tree, request):
    action = incoming_message['action']
    code = incoming_message['error_code']
    if request.get('old_data'):  # nothing else touches the file: any failure, ENOENT included, is unexpected
        return generic_error_handler(logger, incoming_message)
    _settle_failed_mutation(action, dir_tree, request)
    if action in REMOVING_ACTIONS:  # dispatching it reset the name to empty, but the old file may still be there
        _, f = _lookup(dir_tree, request['target'])
        if f is not None:
            f.size_known = False
    if action in ('touch', 'write'):
        _, f = _lookup(dir_tree, request['target'])
        if f is not None and not f.ondisk:
            f.ondisk, f.size_known = None, False  # it may have created the file before failing
            f.name_changed_at = dirtree.clock()
    if action == 'rename_exist' and not request.get('dst_exclusive'):
        _, f = _lookup(dir_tree, request['rename_dest'])
        if f is not None:
            # Lab NFSv4.2: a delete after such a failure got ENOENT. Suspected, not shown: the client silly-renamed
            # the destination away before the rename failed
            f.replace_failed = f.replace_failed or f.ondisk is True
            f.ondisk, f.size_known = None, False
    if action in XATTR_ACTIONS and code == error_codes.UNSUPPORTED:
        dir_tree.xattrs_supported = False
        return False
    if code in BENIGN_ERRORS.get(action, set()):
        return False
    # Linux NFS clients refuse to replace a target they are already silly-renaming (tools/rename_atomicity.py --hold);
    # only a hot target is open on a client while the rename runs
    if action == 'rename_exist' and code == errno.ETXTBSY and not request.get('dst_exclusive'):
        return False
    if action == 'rmdir' and code in (errno.ENOTEMPTY, errno.EEXIST):  # POSIX allows either
        if request.get('verify_empty'):
            logger.error(f"Result Verify FAILED: rmdir of {request['target']} got {incoming_message['error_message']}, "
                         f"but nothing was ever created in it")
            return True
        return False
    if code in STALE_HANDLE_ERRORS:
        if _stale_handle_raced(dir_tree, request):
            if code == errno.EIO:
                return _tolerate(logger, incoming_message, dir_tree, 'EIO with a delete/rename racing')
            logger.debug(f"{action} of {request['target']} raced a delete/rename: {incoming_message['error_message']}")
            return False
        if code == errno.EIO and action == 'read' and not request.get('exclusive'):
            # Lab NFSv4.2: a read overlapping a concurrent write on a contended file came back EIO
            return _tolerate(logger, incoming_message, dir_tree, 'EIO on a contended read')
        logger.error(f"{incoming_message['error_message']} without a racing delete/rename: {action} {request['target']}")
        return generic_error_handler(logger, incoming_message)
    if code == errno.ENOENT and action != 'mkdir':
        return _check_enoent(logger, incoming_message, dir_tree, request)
    return generic_error_handler(logger, incoming_message)
