import xxhash
import os
import random
import errno
import fcntl
import struct
import sys
from stat import S_IMODE, S_ISDIR
from timeit import default_timer as timer

sys.path.append(os.path.join(os.path.dirname(__file__), '..'))
from config import error_codes

__author__ = "samuels"

MAX_DIR_SIZE = 128 * 1024
INLINE = INLINE_MAX_SIZE = 3499
KB1 = 1024
KB4 = KB1 * 4
KB8 = KB1 * 8
KB16 = KB1 * 16
KB32 = KB1 * 32
KB64 = KB1 * 64
KB128 = KB1 * 128
KB256 = KB1 * 256
KB512 = KB1 * 512
MB1 = (1024 * 1024)
GB1 = (1024 * 1024 * 1024)
TB1 = (1024 * 1024 * 1024 * 1024)
MB512 = (MB1 * 512)  # level 1 can map up to 512MB
GB256 = (GB1 * 256)  # level 2 can map up to 256GB
GB512 = (GB1 * 512)  # level 2 can map up to 256GB
TB128 = (TB1 * 128)  # level 3 can map up to 128TB
ZERO_PADDING_START = 128 * MB1  # 128MB
MAX_FILE_SIZE = TB1 + MB1
PADDING = [0, ZERO_PADDING_START]
OFFSETS_LIST = [0, INLINE, KB1, KB4, MB1, MB512, GB1, GB256, GB512, TB1]
CHUNK_SIZES = [KB4, KB8, KB16, KB32, KB64, KB128, KB256, KB512, MB1]

# Every 4 KB block of a write repeats a stamp naming the run, the write and the block's own file offset. Data that
# landed in the wrong file or offset, was left over from another write or run, or is torn, hashes differently and
# can be told apart when the read is diagnosed.
BLOCK = KB4
STAMP = struct.Struct('>8sQQQ')
STAMP_MAGIC = b'PYFSBLK1'
STAMPS_PER_BLOCK = BLOCK // STAMP.size


def stamped(run_id, write_id, offset, size):
    return b''.join(STAMP.pack(STAMP_MAGIC, run_id, write_id, offset + i) * STAMPS_PER_BLOCK
                    for i in range(0, size, BLOCK))


def describe_block(buf, at):
    """What the block read at file offset `at` holds."""
    if not buf:
        return {'at': at, 'kind': 'eof'}
    if not buf.strip(b'\0'):
        return {'at': at, 'kind': 'zeros', 'len': len(buf)}
    head = buf[:STAMP.size]
    if head.startswith(STAMP_MAGIC) and buf == head * STAMPS_PER_BLOCK:
        _, run_id, write_id, offset = STAMP.unpack(head)
        return {'at': at, 'kind': 'stamp', 'run_id': run_id, 'write_id': write_id, 'offset': offset}
    return {'at': at, 'kind': 'torn' if STAMP_MAGIC in buf else 'unknown', 'len': len(buf)}


SCRUB_LEN = KB64
SCRUB_NEAR = MB1 * 4  # earlier sequential writes lie just before the last one


def check_region(buf, at, run_id):
    """Every byte of buf (read at file offset `at`) must be zero or part of a stamp of run_id naming its own 4 KB
    unit. Writes start at any byte, so an overlapping write or a truncate may cut a stamp: up to a stamp's length
    of anything is accepted before an intact stamp, after one, and at the region's ends, and a broken stamp counts
    as cut if another starts inside it or none follows it (misplaced or foreign data repeats its stamp). Returns
    the first bad spot (None if clean), the number of intact stamps and their highest write id."""
    stamps, max_write, end, search = 0, 0, 0, 0
    while True:
        p = buf.find(STAMP_MAGIC, search)
        if p < 0 or p + STAMP.size > len(buf):
            p = len(buf)
        mid = buf[end + STAMP.size - 1:max(0, p - STAMP.size + 1)]
        zeros = len(mid) - len(mid.lstrip(b'\0'))
        if zeros < len(mid):
            return {'at': at + end + STAMP.size - 1 + zeros, 'kind': 'unknown'}, stamps, max_write
        if p == len(buf):
            return None, stamps, max_write
        _, run, write_id, unit = STAMP.unpack_from(buf, p)
        into = at + p - unit
        if run == run_id and write_id and 0 <= into < BLOCK and not into % STAMP.size:
            stamps, max_write, end, search = stamps + 1, max(max_write, write_id), p + STAMP.size, p + STAMP.size
            continue
        inner = buf.find(STAMP_MAGIC, p + 1, p + STAMP.size)
        if inner >= 0:
            search = inner
        elif not buf.startswith(STAMP_MAGIC, p + STAMP.size):
            end = search = p + STAMP.size
        else:
            return {'at': at + p, 'kind': 'stamp', 'run_id': run, 'write_id': write_id, 'offset': unit}, stamps, \
                max_write


def scrub(f, size, last_write_at, run_id):
    """Check a region outside the read's range: next to the last write half the time, else anywhere."""
    if random.random() < 0.5:
        at = max(0, last_write_at - int(random.random() * SCRUB_NEAR))
    else:
        at = int(random.random() * size)
    f.seek(at)
    bad, stamps, max_write = check_region(f.read(SCRUB_LEN), at, run_id)
    result = {'at': at, 'stamps': stamps, 'max_write': max_write}
    if bad:
        result['bad'] = bad
    return result


def first_bad_block(buf, expected, offset):
    for i in range(0, len(expected), BLOCK):
        if buf[i:i + BLOCK] != expected[i:i + BLOCK]:
            return describe_block(buf[i:i + BLOCK], offset + i)
    return None


class DynamoException(EnvironmentError):
    pass


def acquire_lock(flock, fd, lock_type, length, offset):
    try:
        flock.lockf(fd, lock_type, length, offset, 0)
    except OSError as os_error:
        if os_error.errno in (errno.EAGAIN, errno.EACCES):
            raise DynamoException(error_codes.LOCK_CONTENTION, "Byte range is locked by another process")
        if os_error.errno == errno.EIO:
            # NFSv4.1 answers a lock whose stateid a racing delete/rename invalidated with EIO while the client
            # recovers lock state, where NFSv3/NLM answers ESTALE; reported as ESTALE so the server judges it
            # the same way (benign only when a delete/rename raced, see STALE_HANDLE_ERRORS)
            raise DynamoException(errno.ESTALE, "Lock state lost")
        raise


def release_lock(flock, fd, length, offset):
    try:
        flock.lockf(fd, fcntl.LOCK_UN, length, offset, 0)
    except OSError as os_error:
        # Linux reports any non-granted NLM UNLOCK reply as ENOLCK, including NLM4_STALE_FH for a file that was
        # removed or replaced while it was open; on NFSv4 an unlock during lock-state recovery can come back EIO
        if os_error.errno in (errno.ENOLCK, errno.EIO):
            raise DynamoException(error_codes.UNLOCK_FAILED, "Unlock was not granted by the lock server")
        raise


class DataPatterns:
    def __init__(self):
        self.data_patterns_dict = {}

        for _ in range(1000):
            pass


def profiler(f):
    """
    Profiler decorator to measure duration of file operations
    """

    def wrapper(action, mount_point, incoming_data, **kwargs):
        start = timer()
        response = f(action, mount_point, incoming_data, **kwargs)
        end = timer()
        response['duration'] = end - start
        return response

    return wrapper


@profiler
def response_action(action, mount_point, incoming_data, **kwargs):
    return {
        "mkdir": mkdir,
        "list": list_dir,
        "delete": delete,
        "touch": touch,
        "stat": stat,
        "read": read,
        "write": write,
        "rename": rename,
        "rename_exist": rename_exist,
        "rename_dir": rename_dir,
        "rmdir": rmdir,
        "truncate": truncate,
        "symlink": symlink,
        "readlink": readlink,
        "link": link,
        "chmod": chmod,
        "setxattr": setxattr,
        "getxattr": getxattr,
        "listxattr": listxattr,
        "removexattr": removexattr,
    }[action](mount_point, incoming_data, **kwargs)


def mkdir(mount_point, incoming_data, **kwargs):
    outgoing_data = {}
    os.mkdir(''.join([mount_point, incoming_data['target']]))
    outgoing_data['dirsize'] = 0
    return outgoing_data


def list_dir(mount_point, incoming_data, **kwargs):
    listing = {'names': [], 'dirs': []}
    with os.scandir(''.join([mount_point, incoming_data['target']])) as entries:
        for e in entries:
            listing['dirs' if e.is_dir(follow_symlinks=False) else 'names'].append(e.name)
    return listing


def delete(mount_point, incoming_data, **kwargs):
    outgoing_data = {}
    os.remove(''.join([mount_point, incoming_data['target']]))
    outgoing_data['uuid'] = incoming_data['uuid']
    outgoing_data['tid'] = incoming_data['tid']
    return outgoing_data


def touch(mount_point, incoming_data, **kwargs):
    outgoing_data = {}
    # Create only: EEXIST if the name exists. Writing nothing matters on a hot file, where a write may run between
    # the create and any data the touch wrote, which would then land on top of it
    os.close(os.open(''.join([mount_point, incoming_data['target']]), os.O_CREAT | os.O_EXCL | os.O_WRONLY))
    outgoing_data['dirsize'] = 4096  # This field is deprecated since we're counting dir size on server side
    # outgoing_data['uuid'] = incoming_data['uuid']
    return outgoing_data


def observed(st):
    """Inode, size, link count and permission bits the client saw, checked by the controller."""
    return {'ino': st.st_ino, 'seen_size': st.st_size, 'nlink': st.st_nlink, 'mode': S_IMODE(st.st_mode)}


def stat(mount_point, incoming_data, **kwargs):
    outgoing_data = observed(os.stat(''.join([mount_point, incoming_data['target']])))
    outgoing_data['uuid'] = incoming_data['uuid']
    outgoing_data['tid'] = incoming_data['tid']
    return outgoing_data


def data_path(mount_point, incoming_data):
    """The path to open: the target, or a symlink that resolves to it."""
    return mount_point + incoming_data.get('via', incoming_data['target'])


def read(mount_point, incoming_data, **kwargs):
    flock = kwargs['flock']
    offset = incoming_data['offset']
    chunk_size = incoming_data['chunk_size']
    f_path = data_path(mount_point, incoming_data)
    # The default buffer is st_blksize, up to 1 MB on NFS, and every read is rounded up to it
    with open(f_path, 'rb', buffering=KB4) as f:
        outgoing_data = observed(os.fstat(f.fileno()))
        f.seek(offset)
        acquire_lock(flock, f.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB, chunk_size, offset)
        buf = f.read(chunk_size)
        release_lock(flock, f.fileno(), chunk_size, offset)
        outgoing_data['hash'] = xxhash.xxh64(buf).intdigest()
        if chunk_size and outgoing_data['hash'] != incoming_data['hash']:
            expected = stamped(incoming_data['run_id'], incoming_data['write_id'], offset, chunk_size)
            outgoing_data['bad_block'] = first_bad_block(buf, expected, offset)
        outgoing_data['scrub'] = scrub(f, outgoing_data['seen_size'], offset, incoming_data['run_id'])
        outgoing_data['offset'] = offset
        outgoing_data['chunk_size'] = chunk_size
        outgoing_data['uuid'] = incoming_data['uuid']
        outgoing_data['tid'] = incoming_data['tid']
        # outgoing_data['buffer'] = buf[:256].decode()
        return outgoing_data


def write(mount_point, incoming_data, **kwargs):
    outgoing_data = {}
    flock = kwargs['flock']
    if incoming_data['io_type'] == 'sequential':
        offset = incoming_data['offset'] + incoming_data['data_pattern_len']
    else:
        # speed up thing by replacing python's slow randint():
        # https://eli.thegreenplace.net/2018/slow-and-fast-methods-for-generating-random-integers-in-python/
        offset = int(random.random() * MAX_FILE_SIZE)
    chunk_size = CHUNK_SIZES[int(random.random() * len(CHUNK_SIZES))]
    pattern_to_write = stamped(incoming_data['run_id'], incoming_data['write_id'], offset, chunk_size)
    data_hash = xxhash.xxh64(pattern_to_write).intdigest()
    file_path = data_path(mount_point, incoming_data)
    # Create a missing file without O_TRUNC: two writers racing to create it must not wipe each other's data. Through
    # a symlink the file exists; creating would hide a missing link behind a new file under the link's name
    create = 0 if 'via' in incoming_data else os.O_CREAT
    with os.fdopen(os.open(file_path, os.O_RDWR | create, 0o666), 'r+b') as f:
        outgoing_data.update(observed(os.fstat(f.fileno())))
        acquire_lock(flock, f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB, chunk_size, offset)
        f.seek(offset)
        f.write(pattern_to_write)
        f.flush()  # else data smaller than the buffer is only written at close, outside the lock
        release_lock(flock, f.fileno(), chunk_size, offset)
        #  Checking if original data pattern and pattern on disk are the same
        # f.seek(offset)
        # buf = f.read(len(pattern_to_write))
        # read_hash = xxhash.xxh64(buf).intdigest()
        # if read_hash != data_hash:
        #     outgoing_data['dynamo_error'] = error_codes.HASHERR
        #     outgoing_data['bad_hash'] = read_hash
    outgoing_data['chunk_size'] = chunk_size
    outgoing_data['hash'] = data_hash
    outgoing_data['offset'] = offset
    outgoing_data['uuid'] = incoming_data['uuid']
    outgoing_data['io_type'] = incoming_data['io_type']
    outgoing_data['tid'] = incoming_data['tid']
    return outgoing_data


def rename(mount_point, incoming_data, **kwargs):
    outgoing_data = {}
    target = incoming_data['target']
    dst_mount_point = kwargs['dst_mount_point']
    outgoing_data['rename_dest'] = incoming_data['rename_dest']
    os.rename(mount_point + target,
              '/'.join([dst_mount_point + os.path.dirname(target), incoming_data['rename_dest']]))
    outgoing_data['uuid'] = incoming_data['uuid']
    outgoing_data['tid'] = incoming_data['tid']
    return outgoing_data


def rename_exist(mount_point, incoming_data, **kwargs):
    outgoing_data = {}
    src_path = incoming_data['rename_source']
    dst_path = incoming_data['rename_dest']
    if os.path.basename(src_path) == os.path.basename(dst_path):
        raise DynamoException(error_codes.SAMEFILE, "Error: Trying to move file into itself.", src_path)
    # not shutil.move: when rename fails it copies over the destination in place, which is no rename at all
    os.rename(mount_point + src_path, kwargs['dst_mount_point'] + dst_path)
    outgoing_data['rename_source'] = src_path
    outgoing_data['rename_dest'] = dst_path
    outgoing_data['uuid'] = incoming_data['uuid']
    outgoing_data['tid'] = incoming_data['tid']
    return outgoing_data


def rename_dir(mount_point, incoming_data, **kwargs):
    target = incoming_data['target']
    os.rename(mount_point + target,
              '/'.join([kwargs['dst_mount_point'] + os.path.dirname(target), incoming_data['new_name']]))
    return {}


def symlink(mount_point, incoming_data, **kwargs):
    # an absolute link goes through this worker's mount; every client mounts the same VIPs at the same paths
    text = mount_point + incoming_data['link_to'] if incoming_data['absolute'] else incoming_data['link_to']
    os.symlink(text, mount_point + incoming_data['target'])
    return {'text': text}


def readlink(mount_point, incoming_data, **kwargs):
    path = mount_point + incoming_data['target']
    outgoing_data = {'text': os.readlink(path)}
    try:
        st = os.stat(path)
        outgoing_data['follow_ino'], outgoing_data['follow_dir'] = st.st_ino, S_ISDIR(st.st_mode)
    except OSError as e:
        outgoing_data['follow_errno'] = e.errno
    return outgoing_data


def chmod(mount_point, incoming_data, **kwargs):
    path = mount_point + incoming_data['target']
    os.chmod(path, incoming_data['new_mode'])
    # no 'ino': the controller judges the mode itself, not as an observation of the old state
    return {'mode': S_IMODE(os.stat(path).st_mode)}


XATTR_PREFIX = 'user.pyfs_'


def _xattr_call(fn):
    """Run an os.*xattr call, turning missing OS/mount/server support into UNSUPPORTED."""
    if not hasattr(os, 'setxattr'):
        raise DynamoException(error_codes.UNSUPPORTED, "Extended attributes are not supported")
    try:
        return fn()
    except OSError as e:
        if e.errno in (errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS):
            raise DynamoException(error_codes.UNSUPPORTED, "Extended attributes are not supported")
        raise


def setxattr(mount_point, incoming_data, **kwargs):
    path = mount_point + incoming_data['target']
    _xattr_call(lambda: os.setxattr(path, incoming_data['attr'], incoming_data['value'].encode('ascii')))
    return {}


def getxattr(mount_point, incoming_data, **kwargs):
    path = mount_point + incoming_data['target']
    raw = _xattr_call(lambda: os.getxattr(path, incoming_data['attr']))
    return {'value': raw.decode('ascii', errors='replace')}


def listxattr(mount_point, incoming_data, **kwargs):
    path = mount_point + incoming_data['target']
    names = _xattr_call(lambda: os.listxattr(path))
    return {'attrs': sorted(n for n in names if n.startswith(XATTR_PREFIX))}


def removexattr(mount_point, incoming_data, **kwargs):
    path = mount_point + incoming_data['target']
    _xattr_call(lambda: os.removexattr(path, incoming_data['attr']))
    return {}


def link(mount_point, incoming_data, **kwargs):
    os.link(mount_point + incoming_data['target'], kwargs['dst_mount_point'] + incoming_data['link_dest'])
    return {}


def rmdir(mount_point, incoming_data, **kwargs):
    os.rmdir(mount_point + incoming_data['target'])
    return {}


def truncate(mount_point, incoming_data, **kwargs):
    outgoing_data = {}
    padding = random.choice(PADDING)
    offset = random.choice(OFFSETS_LIST) + padding
    with open(data_path(mount_point, incoming_data), 'r+b') as fp:
        outgoing_data.update(observed(os.fstat(fp.fileno())))
        fp.truncate(offset)
        fp.flush()
        os.fsync(fp.fileno())
    outgoing_data['size'] = offset
    outgoing_data['uuid'] = incoming_data['uuid']
    outgoing_data['tid'] = incoming_data['tid']
    return outgoing_data

