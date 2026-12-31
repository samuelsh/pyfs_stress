#!/usr/bin/env python3
"""
Directory Tree integrity test runner
2016 samuel (c)
"""
import multiprocessing
import random
import subprocess
import time
import argparse
import atexit
import json
import os
import shlex
import socket
import sys
import errno
import config
from multiprocessing import Event
from multiprocessing import Process
from logger.pubsub_logger import SUBLogger
from logger.server_logger import ConsoleLogger
from server.async_controller import Controller
from tree import dirtree
from utils import ssh_utils
from utils.shell_utils import ShellUtils

stop_event = Event()
logger = ConsoleLogger(__name__).logger

SSH_PUB_KEY_PATH = os.environ.get(
    "SSH_PUB_KEY_PATH",
    os.path.expanduser(os.path.join('~', '.ssh', 'id_rsa.pub'))
)


def ensure_ssh_key(pub_key_path):
    """Return the contents of the SSH public key, generating a keypair if needed.

    Also ensures the key is present in the local authorized_keys so that
    localhost connections work without password authentication.
    """
    priv_key_path = pub_key_path.rsplit('.pub', 1)[0]
    ssh_dir = os.path.dirname(pub_key_path)
    if not os.path.isfile(pub_key_path):
        os.makedirs(ssh_dir, mode=0o700, exist_ok=True)
        logger.info(f"SSH key not found at {pub_key_path}, generating a new keypair")
        subprocess.check_call(
            ['ssh-keygen', '-t', 'rsa', '-b', '4096', '-N', '', '-f', priv_key_path],
            stdout=subprocess.DEVNULL,
        )
    with open(pub_key_path, 'r') as f:
        pub_key = f.read().strip()

    auth_keys_path = os.path.join(ssh_dir, 'authorized_keys')
    already_authorized = False
    if os.path.isfile(auth_keys_path):
        with open(auth_keys_path, 'r') as f:
            already_authorized = pub_key in f.read()
    if not already_authorized:
        logger.info("Adding public key to local authorized_keys")
        with open(auth_keys_path, 'a') as f:
            f.write(pub_key + '\n')
        os.chmod(auth_keys_path, 0o644)

    return pub_key


def get_args():
    """
    Supports the command-line arguments listed below.
    """

    parser = argparse.ArgumentParser(
        description='vfs_stress Server runner')
    parser.add_argument('cluster', type=str, help='File server name or IP')
    parser.add_argument('-c', '--clients', type=str, nargs='+', help="Space separated list of clients")
    parser.add_argument('-e', '--export', type=str, default="/", help="NFS export name")
    parser.add_argument('--start_vip', type=str, help="Start VIP address range")
    parser.add_argument('--end_vip', type=str, help="End VIP address range")
    parser.add_argument('-m', '--mtype', type=str, default='nfs3', choices=['nfs3', 'nfs4', 'nfs4.1', 'nfs4.2', 'smb1', 'smb2',
                                                                            'smb3'], help='Mount type')
    parser.add_argument('-l', '--locking', type=str, help='Locking Type', choices=['native', 'off'],
                        default="native")
    parser.add_argument('--seed', type=int, default=None,
                        help="Random seed for reproducibility. Logged at startup.")
    parser.add_argument('--strict', action='store_true',
                        help="Fail fast on first unexpected filesystem error")
    parser.add_argument('--duration', type=int, default=None,
                        help="Stop the run after this many seconds (default: run until stopped)")
    parser.add_argument('--lookupcache', type=str, default='none', choices=['none', 'pos', 'all'],
                        help="NFS lookup cache mode (default: %(default)s). With the cache enabled a mount can resolve "
                             "a name to a renamed/deleted file for up to acdirmax seconds, so names changed within "
                             "that window are not checked, nor the data of files renamed within it")
    parser.add_argument('--mount_options', type=str, default='',
                        help="Extra comma separated NFS mount options for clients")
    parser.add_argument('--verify', type=str, metavar='EXPECTED_STATE',
                        help="Instead of a workload, re-read every file listed in an expected_state_*.jsonl written "
                             "at the end of an earlier run (e.g. after a failover or upgrade) and check its data, "
                             "inode and size")
    args = parser.parse_args()
    if args.mtype.startswith('nfs'):
        args.mount_options = ','.join(filter(None, ['lookupcache=' + args.lookupcache, args.mount_options]))
    elif args.mtype.startswith('smb'):
        # cache=none: no stale reads across mounts. actimeo=0: no stale names/attributes. mfsymlinks: store
        # symlinks the Unix way instead of native SMB links. closetimeo=0: close the server handle at close
        # time, not ~1 s later; while it lingers, a rename or delete of that name through another mount fails
        # with EACCES. noserverino: the kernel otherwise autodisables
        # server inode numbers mid-run when a directory listing on one mount races changes via another mount
        # and the server returns a zero file id for an entry; synthetic inode numbers are stable within a
        # mount but differ across mounts, so inode/link-count checks are off then (see check_ino). An explicit
        # serverino/noserverino in --mount_options wins over the default.
        given = {o.split('=', 1)[0] for o in args.mount_options.split(',')}
        defaults = ['cache=none', 'actimeo=0', 'mfsymlinks', 'closetimeo=0']
        if 'serverino' not in given and 'noserverino' not in given:
            defaults.append('noserverino')
        args.mount_options = ','.join(filter(None, [','.join(defaults), args.mount_options]))
    return args


def check_ino(mount_options, mtype='nfs3'):
    """Whether inode numbers and link counts seen by operations can be compared across mounts. Off for SMB
    mounts with noserverino (the default here): the client invents inode numbers per mount, so the same file
    has a different number on each mount and hard links cannot be told apart by number."""
    if not mtype.startswith('smb'):
        return True
    ino = None
    for o in mount_options.split(','):
        if o == 'serverino':
            ino = True
        elif o == 'noserverino':
            ino = False
    return ino is not False


def apply_mtype_defaults(test_config, mtype):
    """SMB run defaults. Overlapping operations on one file (hot files) are off for SMB: a file that is open
    through one connection and deleted or renamed over through another is delete-pending on SMB, and opens,
    locks and writes against it fail with EACCES/EINVAL until the last handle closes, where NFS lets the name
    go. Serializing operations per file keeps those protocol semantics out of the correctness checks."""
    if mtype.startswith('smb'):
        test_config['contended_op_ratio'] = 0
    return test_config


def name_cache_s(mount_options, mtype='nfs3'):
    """How long a client mounted with these options may resolve a name as it was: acdirmax unless the lookup
    cache is off (NFS), or actimeo unless disabled (SMB, default 1 s). Later options override earlier ones."""
    opts = dict((o.split('=', 1) + [''])[:2] for o in mount_options.split(',') if o)
    if mtype.startswith('smb'):
        # The CIFS client caches a negative lookup for about a second even with cache=none, so a name deleted
        # on one mount and recreated on another still answers ENOENT on the first mount for that long;
        # actimeo adds positive-entry caching on top, hence the 2 s floor
        return max(2, int(opts.get('acdirmax', opts.get('actimeo', 1))))
    if opts.get('lookupcache', 'all') == 'none' or 'noac' in opts:
        return 0
    return int(opts.get('acdirmax', opts.get('actimeo', 60)))


def load_config():
    with open(os.path.join("server", "config.json")) as f:
        test_config = json.load(f)
    return test_config


# Client processes are found through the process group of the Python process running dynamo_starter: pool workers
# started by forkserver do not carry its name, and matching on "dynamo" alone also hits anything run from the client
# directory (e.g. a controller using the client venv). When the controller host is also a client, the controller's own
# ssh launcher carries the starter command line too, so the executable must be Python. "-ww": without it ps cuts
# command lines at $COLUMNS.
STARTER_MATCH = "tolower($2) ~ /python[0-9.]*$/ && /[d]ynamo_starter/"
CLIENT_GROUPS = f"ps -wweo pgid=,args= | awk '{STARTER_MATCH} {{print $1}}' | sort -u"
COUNT_CLIENT_PROCESSES_CMD = (f"ps -wweo pgid=,args= | awk '{{n[$1]++}} {STARTER_MATCH} {{s[$1]}} "
                              "END {t=0; for (g in s) t+=n[g]; print t}'")
KILL_CLIENTS_CMD = f"for g in $({CLIENT_GROUPS}); do kill -9 -$g; done"  # no `--`: dash's kill rejects it


def wait_clients_to_start(clients, timeout=120):
    deadline = time.time() + timeout
    while True:
        total_processes = 0
        for client in clients:
            outp = ShellUtils.run_shell_remote_command(client, COUNT_CLIENT_PROCESSES_CMD)
            num_processes_per_client = int(outp)
            logger.info(f"SSH command response with {num_processes_per_client} processes on client {client}")
            total_processes += num_processes_per_client
        if total_processes >= config.MAX_WORKERS_PER_CLIENT * len(clients):
            break
        if time.time() > deadline:
            raise RuntimeError(
                f"Timed out after {timeout}s waiting for client workers to start. "
                f"Expected {config.MAX_WORKERS_PER_CLIENT * len(clients)} processes, "
                f"got {total_processes}. Check client logs for errors."
            )
        time.sleep(1)
    logger.info(f"All {len(clients)} clients started. {total_processes // len(clients)} processes per client")


def _run_remote_logged(host, cmd):
    """Run a remote command via SSH, logging stdout/stderr on failure."""
    import subprocess as sp
    p = sp.Popen(
        ['ssh', '-o', 'ConnectTimeout=30', '-o', 'BatchMode=yes',
         '-o', 'StrictHostKeyChecking=no', host, cmd],
        stdout=sp.PIPE, stderr=sp.PIPE,
    )
    stdout, stderr = p.communicate()
    if p.returncode != 0:
        logger.error(f"Remote command failed on {host}: {cmd}")
        if stdout:
            logger.error(f"  stdout: {stdout.decode().strip()}")
        if stderr:
            logger.error(f"  stderr: {stderr.decode().strip()}")
        raise RuntimeError(f"Remote command failed (rc={p.returncode}): {cmd}")
    elif stdout:
        logger.info(f"  [{host}] {stdout.decode().strip()}")


WHEELS_DIR = 'wheels'


def venv_setup_command(venv_path, requirements, wheels=None):
    """Shell command creating the client venv and installing `requirements` into it, from the `wheels` directory
    only (no network) when given. pip runs only when `requirements` differs from what the venv last installed."""
    pip = f'{venv_path}/bin/pip'
    if wheels:
        install = f'{pip} install -q --no-index --find-links {wheels} -r {requirements}'
    else:
        install = f'{pip} install -q --upgrade pip setuptools wheel && {pip} install -q -r {requirements}'
    installed = f'{venv_path}/installed-requirements.txt'
    return (f'(test -d {venv_path} || python3 -m venv {venv_path}) && '
            f'(cmp -s {requirements} {installed} || ({install} && cp {requirements} {installed}))')


def deploy_clients(clients, access):
    """
    Args:
        access: dict
        clients: list

    Returns: None

    """
    offline = os.path.isdir(WHEELS_DIR)
    if offline:
        logger.info(f"Installing client packages from {WHEELS_DIR}/ only")
    rsa_pub_key = ensure_ssh_key(SSH_PUB_KEY_PATH)
    priv_key_path = SSH_PUB_KEY_PATH.rsplit('.pub', 1)[0]
    for client in clients:
        logger.info(f"Setting SSH connection to {client}")
        ssh_utils.set_key_policy(rsa_pub_key, client, access['user'],
                                 access['password'], key_filename=priv_key_path)
        logger.info(f"Deploying to {client}")
        ShellUtils.run_shell_remote_command_no_exception(client, 'mkdir -p {}'.format(config.DYNAMO_PATH))
        ShellUtils.run_shell_remote_command_no_exception(client, 'rm -rf {}/logs'.format(config.DYNAMO_PATH))
        for subdir in ('client', 'config', 'logger', 'utils'):
            ShellUtils.run_shell_command('rsync',
                                         '-avz {} {}:{}'.format(subdir, client, config.DYNAMO_PATH))
        ShellUtils.run_shell_command('rsync',
                                     '-avz requirements.txt {}:{}'.format(client, config.DYNAMO_PATH))
        if offline:
            ShellUtils.run_shell_command('rsync', '-az --delete {} {}:{}'.format(WHEELS_DIR, client, config.DYNAMO_PATH))
        ShellUtils.run_shell_remote_command_no_exception(client, 'chmod +x {}'.format(config.DYNAMO_BIN_PATH))
        logger.info(f"Setting up venv on {client}")
        venv_path = config.DYNAMO_PATH + '/.venv'
        _run_remote_logged(client, venv_setup_command(venv_path, f'{config.DYNAMO_PATH}/requirements.txt',
                                                      f'{config.DYNAMO_PATH}/{WHEELS_DIR}' if offline else None))
        _run_remote_logged(client, f'{venv_path}/bin/python3 -c "import zmq; print(zmq.__version__)"')


def client_environment(controller_ip):
    """Settings clients must share with the controller. Clients read them from their environment at import time and
    remote SSH sessions do not inherit ours, so they are passed explicitly."""
    return {
        'CTRL_MSG_PORT': config.CTRL_MSG_PORT,
        'PUBSUB_LOGGER_PORT': config.PUBSUB_LOGGER_PORT,
        'MAX_WORKERS_PER_CLIENT': config.MAX_WORKERS_PER_CLIENT,
    }


def build_client_command(controller, cluster, export, mtype, locking_type, start_vip=None, end_vip=None,
                         mount_options=''):
    env = " ".join(f"{k}={shlex.quote(str(v))}" for k, v in client_environment(controller).items())
    venv_python = config.DYNAMO_PATH + '/.venv/bin/python3'
    dynamo_cmd_line = "env {} {} {} --controller {} --server {} --export {} --mtype {} --locking {}".format(
        env, venv_python, config.DYNAMO_BIN_PATH, controller, cluster, export, mtype, locking_type)
    if start_vip and end_vip:
        dynamo_cmd_line += " --start_vip {} --end_vip {}".format(start_vip, end_vip)
    if mount_options:
        dynamo_cmd_line += " --mount_options {}".format(shlex.quote(mount_options))
    return dynamo_cmd_line


def run_clients(cluster, clients, export, mtype, start_vip, end_vip, locking_type, mount_options=''):
    controller = socket.gethostbyname(socket.gethostname())
    dynamo_cmd_line = build_client_command(controller, cluster, export, mtype, locking_type, start_vip, end_vip,
                                           mount_options)
    for client in clients:
        ShellUtils.run_shell_remote_command_background(client, dynamo_cmd_line)
    wait_clients_to_start(clients)


EXIT_OK = 0
EXIT_CRITICAL_ERRORS = 1
EXIT_CRASH = 2


def run_controller(event, test_config, clients_ready_event, file_names=None, seed=None, strict=False,
                   port=config.CTRL_MSG_PORT, verify=None):
    """Controller process entry point. Arguments must stay picklable: the DirTree and the journal are built here
    so the process also works with the 'spawn' and 'forkserver' start methods."""
    from server.journal import OperationJournal
    if seed is not None:
        random.seed(seed)
    try:
        journal = OperationJournal()
        logger.info(f"Operation journal: {journal.path}")
        test_config = dict(test_config, _journal=journal, _strict=strict)
        if verify:
            with open(verify) as f:
                test_config['_verify_entries'] = [json.loads(line) for line in f]
            logger.info(f"Verifying {len(test_config['_verify_entries'])} files from {verify}")
        controller = Controller(event, dirtree.DirTree(file_names), test_config, clients_ready_event, port=port)
        controller.run()
    except Exception:
        logger.exception("Controller crashed")
        sys.exit(EXIT_CRASH)
    sys.exit(EXIT_CRITICAL_ERRORS if controller.critical_errors else EXIT_OK)


def run_sub_logger(ip, stop_event):
    import zmq
    try:
        sub_logger = SUBLogger(ip)
    except zmq.error.ZMQError as e:
        print(f"[sub_logger] Failed to bind: {e}. "
              f"A previous process may still hold the port. "
              f"Try: kill $(lsof -ti :{config.PUBSUB_LOGGER_PORT})")
        return
    poller = zmq.Poller()
    poller.register(sub_logger.sub, zmq.POLLIN)
    while not stop_event.is_set():
        try:
            if poller.poll(timeout=1000):
                topic, message = sub_logger.sub.recv_multipart()
                log_msg = getattr(sub_logger.logger, topic.lower().decode())
                log_msg(message)
        except KeyboardInterrupt:
            break


_child_processes = []


def cleanup(clients=None):
    logger.info("Cleaning up on exit....")
    stop_event.set()
    for proc in _child_processes:
        if proc.is_alive():
            logger.info(f"Terminating child process {proc.name} (pid {proc.pid})")
            proc.terminate()
            proc.join(timeout=5)
            if proc.is_alive():
                proc.kill()
    if clients:
        for client in clients:
            logger.info(f"{client}: Killing workers")
            ShellUtils.run_shell_remote_command_no_exception(client, KILL_CLIENTS_CMD)
            logger.info(f"{client}: Fetching client debug logs to logs/clients/{client}")
            os.makedirs(os.path.join('logs', 'clients', client), exist_ok=True)
            try:
                ShellUtils.run_shell_command('rsync', '-az {}:{}/logs/ logs/clients/{}/'.format(
                    client, config.DYNAMO_PATH, client))
            except Exception as e:
                logger.warning(f"{client}: failed to fetch client logs: {e}")
            logger.info(f"{client}: Unmounting")
            ShellUtils.run_shell_remote_command_no_exception(client, 'sudo umount -fl /mnt/{}'.format('VFS*'))
            logger.info(f"{client}: Removing mountpoint folder/s")
            ShellUtils.run_shell_remote_command_no_exception(client, 'sudo rm -fr /mnt/{}'.format('VFS*'))


def main():
    file_names = None
    clients_ready_event = multiprocessing.Manager().Event()
    args = get_args()

    seed = args.seed if args.seed is not None else int(time.time() * 1000) % (2**31)
    logger.info(f"Random seed: {seed} (use --seed {seed} to reproduce)")

    try:
        with open(config.FILE_NAMES_PATH, 'r') as f:
            file_names = f.readlines()
    except IOError as io_error:
        if io_error.errno == errno.ENOENT:
            pass
    logger.debug(f"{__name__} Logger initialised {logger}")
    atexit.register(cleanup, clients=args.clients)
    clients_list = args.clients
    logger.info("Loading Test Configuration")
    test_config = load_config()
    test_config['name_cache_s'] = name_cache_s(args.mount_options, args.mtype)
    test_config['check_ino'] = check_ino(args.mount_options, args.mtype)
    # CIFS synthesizes the permission bits it reports (from the mount uid/gid and the read-only attribute),
    # so a mode set through an SMB mount cannot be compared with what another mount sees
    test_config['check_mode'] = not args.mtype.startswith('smb')
    apply_mtype_defaults(test_config, args.mtype)
    logger.info("Starting SUB Logger process")
    sub_logger_process = Process(target=run_sub_logger, name="sub_logger",
                                 args=(socket.gethostbyname(socket.gethostname()), stop_event))
    sub_logger_process.daemon = True
    sub_logger_process.start()
    _child_processes.append(sub_logger_process)
    logger.info("Controller started")
    time.sleep(10)
    deploy_clients(clients_list, test_config['access']['client'])
    logger.info(f"Done deploying clients: {clients_list}")
    run_clients(args.cluster, clients_list, args.export, args.mtype, args.start_vip, args.end_vip, args.locking,
                args.mount_options)
    clients_ready_event.set()
    logger.info("Dynamo started on all clients ....")
    logger.info("Starting controller")
    controller_process = Process(target=run_controller, name="controller",
                                 args=(stop_event, test_config, clients_ready_event),
                                 kwargs={'file_names': file_names, 'seed': seed, 'strict': args.strict,
                                         'verify': args.verify})
    controller_process.start()
    _child_processes.append(controller_process)
    controller_process.join(timeout=args.duration)
    if controller_process.is_alive():
        logger.info(f"Duration of {args.duration}s reached, stopping the run")
        stop_event.set()
        controller_process.join()
    exit_code = controller_process.exitcode
    if exit_code == EXIT_OK:
        logger.info('All done: no critical errors')
    elif exit_code == EXIT_CRITICAL_ERRORS:
        logger.error('All done: critical errors detected, see controller log for details')
    else:
        logger.error(f'Controller exited abnormally (exit code {exit_code})')
        exit_code = EXIT_CRASH
    return exit_code


# Start program
if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print('CTRL + C was pressed. Waiting for Controller to stop...')
        stop_event.set()
        sys.exit(130)
    except Exception as e:
        logger.exception(e)
        sys.exit(EXIT_CRASH)
