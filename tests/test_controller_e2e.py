"""
End-to-end controller tests over real ZMQ sockets with in-process fake clients running real client operations.
"""
import json
import logging
import multiprocessing
import os
import queue
import socket
import sys
import threading
import time

import pytest
import zmq

ROOT = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, 'client'))

import config  # noqa: E402
import dynamo  # noqa: E402
import fileops_server  # noqa: E402
import response_actions as client_actions  # noqa: E402
from locking import FLock  # noqa: E402
from server import async_controller, request_actions, response_actions as server_responses  # noqa: E402
from server.async_controller import AsyncControllerServer, Controller, Job  # noqa: E402
from server.collector import Collector  # noqa: E402
from server.journal import OperationJournal  # noqa: E402
from server.response_actions import involved  # noqa: E402
from tree import dirtree  # noqa: E402
from tree.dirtree import DirTree, Directory, File  # noqa: E402

WORKLOAD = {
    "io_types": {"sequential": 100},
    "file_ops": {"mkdir": 5, "list": 5, "delete": 5, "touch": 10, "stat": 5, "read": 15, "rename": 5,
                 "rename_exist": 5, "rename_dir": 5, "rmdir": 5, "write": 15, "truncate": 5, "symlink": 4,
                 "readlink": 6, "link": 5},
}


def free_port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def wait_for(predicate, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


class FakeClient(threading.Thread):
    def __init__(self, port, mount_point, stop, name, tamper=None):
        super().__init__(daemon=True, name=name)
        self.port = port
        self.stop = stop
        self.tamper = tamper
        self.worker = object.__new__(dynamo.Dynamo)
        self.worker.logger = logging.getLogger(name)
        self.worker.mount_points = [mount_point]
        self.worker.flock = FLock('native')

    def run(self):
        context = zmq.Context()
        sock = context.socket(zmq.DEALER)
        sock.setsockopt(zmq.LINGER, 0)
        sock.identity = self.name.encode()
        sock.connect(f"tcp://127.0.0.1:{self.port}")
        sock.send_json({'message': 'connect', 'protocol': config.PROTOCOL_VERSION})
        poller = zmq.Poller()
        poller.register(sock, zmq.POLLIN)
        while not self.stop.is_set():
            if not poller.poll(50):
                continue
            job_id, work = sock.recv_json()
            msg = self.worker._do_work(work)
            if self.tamper:
                self.tamper(work, msg)
            sock.send_json({'message': 'job_done', 'result': msg, 'job_id': job_id})
        sock.close()
        context.term()


@pytest.fixture
def run_dir(tmp_path, monkeypatch):
    (tmp_path / 'logs').mkdir()
    (tmp_path / 'workloads').mkdir()
    (tmp_path / 'workloads' / 'e2e.json').write_text(json.dumps(WORKLOAD))
    (tmp_path / 'mnt').mkdir()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(client_actions, 'OFFSETS_LIST', [0, 100, 4096])
    monkeypatch.setattr(client_actions, 'PADDING', [0])
    monkeypatch.setattr(client_actions, 'CHUNK_SIZES', client_actions.CHUNK_SIZES[:3])
    yield tmp_path
    for name in ('logger.server_logger', '__Collector__'):
        for handler in logging.getLogger(name).handlers[:]:
            logging.getLogger(name).removeHandler(handler)
            handler.close()


def start_controller(run_dir, n_clients, strict, tamper=None, **config):
    port = free_port()
    stop_event = threading.Event()
    ready = threading.Event()
    ready.set()
    controller = Controller(stop_event, DirTree(), dict(config, workload='e2e', _strict=strict), ready, port=port)
    controller.max_jobs_per_worker = 4
    clients_stop = threading.Event()
    clients = [FakeClient(port, str(run_dir / 'mnt'), clients_stop, f"fake{i}", tamper) for i in range(n_clients)]
    for c in clients:
        c.start()
    run_thread = threading.Thread(target=controller.run, daemon=True)
    run_thread.start()
    return controller, stop_event, run_thread, clients_stop


def test_server_thread_forwards_every_message_and_stops():
    port = free_port()
    stop_event = threading.Event()
    incoming, outgoing = queue.Queue(), queue.Queue()
    server = AsyncControllerServer(logging.getLogger('test'), stop_event, incoming, outgoing, port=port)
    server.start()
    context = zmq.Context()
    client = context.socket(zmq.DEALER)
    client.setsockopt(zmq.LINGER, 0)
    client.identity = b'c1'
    client.connect(f"tcp://127.0.0.1:{port}")
    n = 2000
    for i in range(n):
        client.send_json({'message': 'job_done', 'job_id': i})
    assert wait_for(lambda: incoming.qsize() == n, timeout=10), f"received {incoming.qsize()} of {n}"
    assert incoming.get() == (b'c1', {'message': 'job_done', 'job_id': 0})

    outgoing.put((b'c1', 'job-1', {'action': 'stat'}))
    assert client.poll(5000)
    assert client.recv_json() == ['job-1', {'action': 'stat'}]

    stop_event.set()
    server.join(timeout=2)
    assert not server.is_alive()
    client.close()
    context.term()


@pytest.mark.parametrize("contended_op_ratio, name_cache_s", [(0, 0), (0.5, 0), (0, 0.05)])
def test_concurrent_run_has_no_false_positives_and_stops_cleanly(run_dir, monkeypatch, contended_op_ratio,
                                                                 name_cache_s):
    overlapped = []

    def checked_involved(dir_tree, request):
        held = involved(dir_tree, request)
        overlapped.extend(f for f in held if isinstance(f, File) and f.busy and not f.contended)
        # only a directory's own rename may start while it is locked
        overlapped.extend(d for d in held if isinstance(d, Directory) and d.locked and d.path != request['target'])
        return held

    monkeypatch.setattr(async_controller, 'involved', checked_involved)
    # directories retire and new, empty ones get created, so some rmdir can succeed
    monkeypatch.setattr(server_responses, 'MAX_FILES_PER_DIR', 40)
    controller, stop_event, run_thread, clients_stop = start_controller(run_dir, n_clients=4, strict=False,
                                                                        contended_op_ratio=contended_op_ratio,
                                                                        name_cache_s=name_cache_s)
    try:
        stats, links = controller.test_stats, controller.dir_tree.link_checks
        assert wait_for(lambda: stats['success']['read'] > 50 and stats['success']['rename_dir']
                        and stats['success']['rmdir'] and stats['failed']['rmdir']
                        and links['file'] and links['dir'] and links['dangling'], timeout=30)
    finally:
        stop_event.set()
        run_thread.join(timeout=10)
        clients_stop.set()
    assert not run_thread.is_alive()
    assert not controller._server_thread.is_alive()
    assert controller.test_stats['total'] > 200
    assert controller.critical_errors == 0
    assert controller.dir_tree.name_cache_s == name_cache_s
    checks = controller.dir_tree.read_checks
    assert checks['verified'] > 0
    assert controller.dir_tree.scrub_checks['regions'] == controller.test_stats['success']['read']
    assert controller.dir_tree.scrub_checks['with_data'] > 0
    assert sum(checks.values()) == controller.test_stats['success']['read']
    assert not overlapped, "a job was dispatched on an exclusive file or under a directory being renamed"
    assert controller.test_stats['success']['rename_dir'] > 0
    assert controller.dir_tree.listed_names_checked > 0
    if not contended_op_ratio:  # contention leaves only a handful of exclusive files
        assert controller.dir_tree.observed_checks['inode'] > 0 and controller.dir_tree.observed_checks['size'] > 0
        if not name_cache_s:
            assert controller.dir_tree.observed_checks['shared nlink'] > 0
    assert controller.test_stats['success']['rmdir'] > 0 and controller.test_stats['failed']['rmdir'] > 0
    assert any(d.hot for d in controller.dir_tree.active) == bool(contended_op_ratio)
    pending = [job for work in controller.client_workers.values() for job in work.values()]
    directories = all_dirs(controller.dir_tree.root)
    held = sum(d.busy + sum(f.busy for f in d.files_dict.values()) + sum(l.busy for l in d.links.values())
               for d in directories)
    # the stop can catch one built but undispatched job, which also holds the other names of a hard-linked file
    links = max((len(f.group.members) for d in directories for f in d.files_dict.values() if f.group), default=1)
    assert 0 <= held - sum(len(job.held) for job in pending) <= 2 * links + 2 * dirtree.MAX_DIR_DEPTH, \
        f"busy counts leaked (largest link group {links})"


def test_expected_state_of_a_run_verifies_cleanly_and_catches_corruption(run_dir, monkeypatch):
    monkeypatch.setattr(server_responses, 'MAX_FILES_PER_DIR', 10)  # directories retire, so old data gets re-read
    monkeypatch.setattr(request_actions, 'OLD_DATA_READ_RATIO', 0.5)
    controller, stop_event, run_thread, clients_stop = start_controller(run_dir, n_clients=4, strict=False)
    try:
        assert wait_for(lambda: controller.dir_tree.old_data_checked > 10 and len(controller.dir_tree.archive) > 5,
                        timeout=30)
    finally:
        stop_event.set()
        run_thread.join(timeout=10)
        clients_stop.set()
    assert controller.critical_errors == 0
    entries = list(controller.dir_tree.expected_state())
    assert len(entries) > 1
    with open(str(run_dir / 'mnt') + entries[0]['target'], 'r+b') as f:
        f.seek(entries[0]['offset'])
        f.write(b'X')

    verifier, _, verify_thread, verify_clients_stop = start_controller(run_dir, n_clients=2, strict=False,
                                                                       _verify_entries=entries)
    verify_thread.join(timeout=30)
    verify_clients_stop.set()
    assert not verify_thread.is_alive(), "verification stops once every file has been read"
    assert verifier.dir_tree.old_data_checked == verifier.test_stats['total'] == len(entries)
    assert verifier.critical_errors == 1


def all_dirs(d):
    return [d] + [x for c in d.children.values() for x in all_dirs(c)]


def _controller_with_workers(workers, deadline=300):
    controller = object.__new__(Controller)
    controller.logger = logging.getLogger('test')
    controller.client_workers = workers
    controller._stalled_workers = set()
    controller.max_jobs_per_worker = 4
    controller.job_deadline = deadline
    controller._next_deadline_check = 0
    controller.critical_errors = 0
    controller._strict = False
    return controller


def _sent_job(sent_at):
    job = Job({'action': 'write', 'data': {'target': '/d/f'}})
    job.sent_at = sent_at
    return job


def test_a_full_worker_gets_its_next_job_as_soon_as_a_result_arrives(run_dir):
    controller, stop_event, run_thread, clients_stop = start_controller(run_dir, n_clients=1, strict=False)
    controller.max_jobs_per_worker = 1
    try:
        time.sleep(1)
    finally:
        stop_event.set()
        run_thread.join(timeout=10)
        clients_stop.set()
    assert controller.test_stats['total'] > 50, "a fixed 100 ms wait between jobs allows about 10 per second"


def test_job_building_does_not_spin_while_every_directory_is_blocked(monkeypatch):
    controller = _controller_with_workers({})
    controller._verify_entries, controller._work_to_requeue = None, []
    controller._clock = time.monotonic
    controller.file_operations, controller.io_types = [('stat', 100)], [('random', 100)]
    controller._incoming_message_queue = queue.Queue()
    controller._dir_tree = DirTree()
    directory = controller._dir_tree.new_dir()
    controller._dir_tree.activate(directory)
    directory.locked = True
    controller.stop_event = threading.Event()
    picks = []
    monkeypatch.setattr(async_controller, 'request_action', lambda *args, **kwargs: picks.append(1))
    threading.Timer(0.3, controller.stop_event.set).start()
    assert list(controller.get_next_job) == []
    assert 0 < len(picks) <= 400, "picks must be at least a millisecond apart"


def test_every_result_is_journaled(run_dir):

    journal = OperationJournal(str(run_dir / 'logs'))
    controller, stop_event, run_thread, clients_stop = start_controller(run_dir, n_clients=2, strict=False,
                                                                        _journal=journal)
    try:
        time.sleep(0.5)
    finally:
        stop_event.set()
        run_thread.join(timeout=10)
        clients_stop.set()
    with open(journal.path) as f:
        events = [json.loads(line)['event'] for line in f]
    assert events.count('result') == controller.test_stats['total'] > 0


def test_a_worker_from_another_protocol_version_gets_no_work():
    controller = _controller_with_workers({})
    controller._handle_worker_message(b'old', {'message': 'connect'})
    assert controller.client_workers == {} and controller.critical_errors == 1
    controller._handle_worker_message(b'new', {'message': 'connect', 'protocol': config.PROTOCOL_VERSION})
    assert list(controller.client_workers) == [b'new'] and controller.critical_errors == 1


def test_a_disconnect_journals_each_requeued_job(tmp_path):
    controller = _controller_with_workers({b'w1': {'j1': object(), 'j2': object()}})
    controller._work_to_requeue = []
    controller._journal = OperationJournal(str(tmp_path))
    controller._handle_worker_message(b'w1', {'message': 'disconnect'})
    controller._journal.close()
    with open(controller._journal.path) as f:
        assert [(e['event'], e['job_id']) for e in map(json.loads, f)] == [('requeued', 'j1'), ('requeued', 'j2')]
    assert len(controller._work_to_requeue) == 2


def test_overdue_worker_is_reported_once_and_skipped_until_it_recovers():
    now = [1000.0]
    hung, late = _sent_job(0), _sent_job(1)
    controller = _controller_with_workers({b'w1': {hung.id: hung, late.id: late}, b'w2': {}})
    controller._clock = lambda: now[0]
    controller._check_deadlines()
    assert controller.critical_errors == 1
    assert controller._get_next_worker_id() == b'w2'
    controller.client_workers[b'w2'] = {j.id: j for j in (_sent_job(now[0]) for _ in range(4))}
    assert controller._get_next_worker_id() is None, "a stalled worker must get no work even with free slots"
    now[0] += 5
    controller._check_deadlines()
    assert controller.critical_errors == 1, "one report per stall, not per job or per check"
    controller.client_workers[b'w1'].clear()
    controller.client_workers[b'w2'].clear()
    now[0] += 5
    controller._check_deadlines()
    assert controller._stalled_workers == set()
    assert controller._get_next_worker_id() in (b'w1', b'w2')


def test_jobs_within_deadline_are_not_reported():
    job = _sent_job(990)
    controller = _controller_with_workers({b'w1': {job.id: job}}, deadline=300)
    controller._clock = lambda: 1000.0
    controller._check_deadlines()
    assert controller.critical_errors == 0 and controller._get_next_worker_id() == b'w1'


def test_jobs_without_a_result_are_reported_oldest_first(caplog, monkeypatch):
    monkeypatch.setattr(async_controller, 'IN_FLIGHT_REPORTED', 2)
    jobs = [_sent_job(t) for t in (900, 100, 990)]
    controller = _controller_with_workers({b'w1': {jobs[0].id: jobs[0], jobs[1].id: jobs[1]},
                                           b'w2': {jobs[2].id: jobs[2]}})
    controller._clock = lambda: 1000.0
    with caplog.at_level(logging.WARNING, logger='test'):
        assert controller._report_in_flight() == 3
    assert [r.getMessage() for r in caplog.records] == [
        "[b'w1']: no result at shutdown for write /d/f, sent 900s before",
        "[b'w1']: no result at shutdown for write /d/f, sent 100s before"]


@pytest.mark.parametrize("checks, expected_critical", [
    ({'verified': 4, 'skipped': 96}, 1),  # below 5% of 100 reads
    ({'verified': 5, 'verified_empty': 95}, 0),
    ({'verified': 0, 'skipped': 99}, 0),  # too few reads to judge
])
def test_run_fails_when_too_few_reads_are_verified(checks, expected_critical):
    controller = object.__new__(Controller)
    controller.logger = logging.getLogger('test')
    controller._dir_tree = DirTree()
    controller._dir_tree.read_checks.update(checks)
    controller.min_verified_read_ratio = 0.05
    controller.critical_errors = 0
    controller._check_read_coverage()
    assert controller.critical_errors == expected_critical


def test_strict_mode_stops_run_on_detected_corruption(run_dir):
    def flip_read_hash(work, msg):
        if work['action'] == 'read' and msg['result'] == 'success':
            msg['data']['hash'] ^= 1

    controller, stop_event, run_thread, clients_stop = start_controller(run_dir, n_clients=2, strict=True,
                                                                        tamper=flip_read_hash)
    try:
        run_thread.join(timeout=30)
    finally:
        stop_event.set()
        clients_stop.set()
    assert not run_thread.is_alive()
    assert controller.critical_errors >= 1


def test_collector_reports_on_controller_thread_state(run_dir):
    controller, stop_event, run_thread, clients_stop = start_controller(run_dir, n_clients=2, strict=False)
    try:
        assert wait_for(lambda: controller.test_stats['total'] > 20, timeout=30)
    finally:
        stop_event.set()
        run_thread.join(timeout=10)
        clients_stop.set()
    controller._collector.report(controller)
    assert "Total file operations executed" in (run_dir / 'logs' / 'test_stats.log').read_text()


def test_collector_reports_once_per_interval(run_dir):
    now = [100.0]
    collector = Collector(interval=60, clock=lambda: now[0])
    reports = []
    collector.report = reports.append
    assert not collector.maybe_report('controller')
    now[0] += 60
    assert collector.maybe_report('controller')
    assert not collector.maybe_report('controller')
    assert reports == ['controller']


@pytest.mark.parametrize("critical_errors, expected", [(0, 0), (3, 1)])
def test_run_controller_exit_code(run_dir, monkeypatch, critical_errors, expected):
    class FakeController:
        def __init__(self, *args, **kwargs):
            self.critical_errors = critical_errors

        def run(self):
            pass

    monkeypatch.setattr(fileops_server, 'Controller', FakeController)
    with pytest.raises(SystemExit) as exit_info:
        fileops_server.run_controller(None, {}, None)
    assert exit_info.value.code == expected


def test_run_controller_crash_exit_code(run_dir, monkeypatch):
    class CrashingController:
        def __init__(self, *args, **kwargs):
            raise RuntimeError("boom")

    monkeypatch.setattr(fileops_server, 'Controller', CrashingController)
    with pytest.raises(SystemExit) as exit_info:
        fileops_server.run_controller(None, {}, None)
    assert exit_info.value.code == fileops_server.EXIT_CRASH


def test_run_controller_works_with_spawn_start_method(run_dir):
    ctx = multiprocessing.get_context('spawn')
    stop_event, ready = ctx.Event(), ctx.Event()
    stop_event.set()
    ready.set()
    proc = ctx.Process(target=fileops_server.run_controller, args=(stop_event, {'workload': 'e2e'}, ready),
                       kwargs={'seed': 1, 'strict': True, 'port': free_port()})
    proc.start()
    proc.join(timeout=60)
    assert proc.exitcode == fileops_server.EXIT_OK
    assert list((run_dir / 'logs').glob('journal_*.jsonl'))
