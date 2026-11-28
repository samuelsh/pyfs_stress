"""
Request builders. Besides the fields the client needs, every request records what the controller expected at
dispatch time ('verify_exists', 'ns_gen', 'ns_quiet', 'hgen', 'handles_quiet', 'verify_data', 'wgen', 'src_state').
Response handlers compare
against this snapshot instead of timestamps, so verification does not depend on client clocks.

Files are picked with Directory.get_random_file(), which skips files that already have an operation in flight unless
they are contended (hot). For all other files the snapshot is exact; the race fields only matter for hot files.
"""
from utils import shell_utils

__author__ = "samuels"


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
        "truncate": truncate_request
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


def _expect_file(data, f, removes=False):
    """Record whether f must exist when the request runs. Call before any other bookkeeping on f."""
    data['verify_exists'] = f.ondisk and f.ns_quiet
    data['ns_quiet'] = f.ns_quiet
    data['handles_quiet'] = f.handles_quiet
    if removes:
        f.begin_remove()
    data['ns_gen'] = f.ns_gen
    data['hgen'] = f.handle_gen


def mkdir_request(logger, dir_tree, **kwargs):
    data = {}
    target = 'None'
    if len(dir_tree.synced_nodes) > 10 or len(dir_tree.nids) > 10:
        return None
    logger.debug(f"DEBUG NIDS: {dir_tree.nids}")
    logger.debug(f"DEBUG SYNCED_DIRS: {dir_tree.synced_nodes}")
    dir_tree.append_node()
    logger.debug(
        f"Controller: New dir appended to list {dir_tree.get_last_node_tag()}")
    target_dir = dir_tree.get_random_dir_not_synced()
    if target_dir:
        target = target_dir.data.name
        logger.debug(
            f"Controller: Dir {target} current size is {dir_tree.get_last_node_data().size}")
    data['target'] = target
    return data


def list_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir_synced()
    if not rdir:
        return None
    target = rdir.data.name
    data['target'] = "/".join(['', target])
    data['verify_exists'] = rdir.data.ondisk
    return data


def delete_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir_synced()
    if not rdir:
        return None
    file_to_delete = rdir.data.get_random_file()
    if not file_to_delete:
        return None
    fname = file_to_delete.name
    target = "/".join(['', rdir.tag, fname])
    uuid = file_to_delete.uuid
    file_to_delete.tid += 1
    _expect_file(data, file_to_delete, removes=True)
    data['tid'] = file_to_delete.tid
    data['target'] = target
    data['uuid'] = uuid
    return data


def touch_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir_synced()
    if not rdir:
        return None
    fname = rdir.data.touch()
    target = "/".join(['', rdir.tag, fname])
    data['target'] = target
    data['verify_exists'] = rdir.data.ondisk
    _record_incarnation(data, rdir.data.get_file_by_name(fname))
    return data


def stat_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir_synced()
    if not rdir:
        return None
    rfile = rdir.data.get_random_file()
    if not rfile:
        return None
    fname = rfile.name
    target = "/".join(['', rdir.tag, fname])
    uuid = rfile.uuid
    rfile.tid += 1
    _expect_file(data, rfile)
    data['tid'] = rfile.tid
    data['target'] = target
    data['uuid'] = uuid
    return data


def read_request(logger, dir_tree, **kwargs):
    data = {}
    rdir = dir_tree.get_random_dir_synced()
    if not rdir:
        return None
    rfile = rdir.data.get_random_file()
    if not rfile:
        return None
    fname = rfile.name
    target = "/".join(['', rdir.tag, fname])
    rfile.tid += 1
    _expect_file(data, rfile)
    data['tid'] = rfile.tid
    data['target'] = target
    data['run_id'] = dir_tree.run_id
    data['write_id'] = rfile.write_id
    data['chunk_size'] = rfile.data_pattern_len
    data['hash'] = rfile.data_pattern_hash
    data['offset'] = rfile.data_pattern_offset
    data['uuid'] = rfile.uuid
    data['verify_data'] = rfile.verifiable
    data['wgen'] = rfile.write_gen
    return data


def write_request(logger, dir_tree, **kwargs):
    data = {}
    wdir = dir_tree.get_random_dir_synced()
    if not wdir:
        return None
    wfile = wdir.data.get_random_file()
    if not wfile:
        return None
    fname = wfile.name
    target = "/".join(['', wdir.tag, fname])
    wfile.tid += 1
    _expect_file(data, wfile)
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
    rdir = dir_tree.get_random_dir_synced()
    if not rdir:
        return None
    file_to_rename = rdir.data.get_random_file()
    if not file_to_rename:
        return None
    fname = file_to_rename.name
    target = "/".join(['', rdir.tag, fname])
    uuid = file_to_rename.uuid
    file_to_rename.tid += 1
    _snapshot_rename_source(data, file_to_rename)
    data['tid'] = file_to_rename.tid
    data['target'] = target
    data['uuid'] = uuid
    data['rename_dest'] = shell_utils.StringUtils.get_random_string_nospec(64)
    return data


def _snapshot_rename_source(data, src):
    """The renamed content is known only if the source was quiet at dispatch. 'wgen' is taken after the removal
    is recorded, so any write to the old name dispatched later invalidates it."""
    data['verify_data'] = src.verifiable and src.ns_quiet
    data['src_state'] = src.data_state()
    _expect_file(data, src, removes=True)
    data['wgen'] = src.write_gen


def rename_exist_request(logger, dir_tree, **kwargs):
    data = {}
    rdir_src = dir_tree.get_random_dir_synced()
    rdir_dst = dir_tree.get_random_dir_synced()
    if not rdir_src or not rdir_dst:
        return None
    src_file_to_rename = rdir_src.data.get_random_file()
    dst_file = rdir_dst.data.get_random_file()
    if not src_file_to_rename or not dst_file:
        return None
    src_fname = src_file_to_rename.name
    dst_fname = dst_file.name
    target = "/".join(['', rdir_src.tag, src_fname])
    data['rename_dest'] = "/".join(['', rdir_dst.tag, dst_fname])
    uuid = src_file_to_rename.uuid
    src_file_to_rename.tid += 1
    _snapshot_rename_source(data, src_file_to_rename)
    data['dst_ns_gen'] = dst_file.ns_gen
    data['dst_ns_quiet'] = dst_file.ns_quiet
    _record_handles(data, dst_file, prefix='dst_', replaces=True)
    dst_file.begin_write()
    data['tid'] = src_file_to_rename.tid
    data['target'] = target
    data['uuid'] = uuid
    data['rename_source'] = target
    return data


def truncate_request(logger, dir_tree, **kwargs):
    data = {}
    tdir = dir_tree.get_random_dir_synced()
    if not tdir:
        return None
    file_to_truncate = tdir.data.get_random_file()
    if not file_to_truncate:
        return None
    fname = file_to_truncate.name
    target = "/".join(['', tdir.tag, fname])
    uuid = file_to_truncate.uuid
    file_to_truncate.tid += 1
    _expect_file(data, file_to_truncate)
    # Truncate keeps the recorded range, so it can't make unknown data known
    data['verify_data'] = file_to_truncate.verifiable
    file_to_truncate.begin_write()
    data['tid'] = file_to_truncate.tid
    data['target'] = target
    data['uuid'] = uuid
    return data
