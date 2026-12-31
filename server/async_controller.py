"""
Asynchronous Server logic is here
2016 samuels (c)
"""
import queue
import json
import random
import time
import uuid
import os
import zmq
from collections import Counter
from threading import Thread
from config import CTRL_MSG_PORT, PROTOCOL_VERSION
from logger import server_logger
from server import helpers
from server.collector import Collector
from server.request_actions import old_data_read, request_action
from server.response_actions import involved, response_action

MAX_DIR_SIZE = 128 * 1024
POLL_TIMEOUT_MS = 1  # a job queued while the socket thread polls waits up to this long to be sent
IO_BATCH = 1000
THREAD_JOIN_TIMEOUT = 5
MAX_JOBS_PER_WORKER = 4
# Lab iops_rw runs verify 0.42-0.55 of reads, 0.19 in a slow-cluster phase, 0.30 with --lookupcache all.
# ponytail: one global floor; workloads with few writes (workload1) may need their own (config: min_verified_read_ratio)
MIN_VERIFIED_READ_RATIO = 0.1
MIN_READS_TO_JUDGE = 100
# A job outstanding this long means a hung operation or a dead worker. Lab saw single operations take 137 s
# while the cluster was degraded.
JOB_DEADLINE_S = 300
DEADLINE_CHECK_INTERVAL_S = 1
IN_FLIGHT_REPORTED = 10  # jobs without a result listed at shutdown; the summary has the full count
DISPATCH_WAIT_S = 0.1  # longest wait for a result while every worker is full; stop and deadlines are checked between
# Wait between picks while no directory takes operations. Short: only a later mkdir, rename_dir or rmdir pick helps
BLOCKED_WAIT_S = 0.001


__author__ = 'samuels'


def weighted_choice(choices):
    values, weights = zip(*choices)
    return random.choices(values, weights=weights, k=1)[0]


def load_workload(name):
    with open(os.path.join("workloads", name + ".json")) as f:
        test_config = json.load(f)
    return test_config


class Job(object):
    def __init__(self, work, held=()):
        self.id = uuid.uuid4().hex
        self.work = work
        self.held = held  # tracked files and directories held busy until the result is processed
        self.sent_at = None


class Controller(object):
    def __init__(self, stop_event, dir_tree, test_config, clients_ready_event, port=CTRL_MSG_PORT):
        """
        Args:
            stop_event: Event
            dir_tree: DirTree
            port: int
        """
        try:
            self.stop_event = stop_event
            self.clients_ready_event = clients_ready_event
            self.logger = server_logger.Logger().logger
            self._dir_tree = dir_tree  # Controlled going to manage directory tree structure
            self.config = {}
            self.client_workers = {}
            self.file_operations = {}  # Contains pre-loaded file operations priorities for weighted choice method
            self.config = test_config
            self._journal = test_config.get('_journal')
            self._strict = test_config.get('_strict', False)
            self._verify_entries = test_config.get('_verify_entries')  # --verify: only re-read these files
            self.critical_errors = 0
            self.test_stats = {'total': 0, 'success': Counter(total=0), 'failed': Counter(total=0)}
            self.logger.info(f"Loading workload: {self.config['workload']}")
            workload = load_workload(self.config['workload'])
            fops = workload['file_ops']
            # Checking if file ops weight are exactly 100%
            weights_total = 0
            for _, v in fops.items():
                weights_total += v
            if weights_total != 100:
                raise ValueError(f"Bad total weight of file operations. Got {weights_total}, 100 is expected")
            self.file_operations = [(k, v) for k, v in fops.items()]
            # Checking if io types weight are exactly 100%
            io_types = workload['io_types']
            weights_total = 0
            for _, v in io_types.items():
                weights_total += v
            if weights_total != 100:
                raise ValueError(f"Bad total weight of file operations. Got {weights_total}, 100 is expected")
            self.io_types = [(k, v) for k, v in io_types.items()]
            # Each client worker executes jobs one at a time; a deeper queue only makes the dispatch-time
            # expectations stale and keeps files unverifiable because writes are always in flight.
            self.max_jobs_per_worker = test_config.get('max_jobs_per_worker', MAX_JOBS_PER_WORKER)
            self.min_verified_read_ratio = test_config.get('min_verified_read_ratio', MIN_VERIFIED_READ_RATIO)
            dir_tree.contended_op_ratio = test_config.get('contended_op_ratio', dir_tree.contended_op_ratio)
            dir_tree.name_cache_s = test_config.get('name_cache_s', 0)
            dir_tree.check_ino = test_config.get('check_ino', True)
            dir_tree.check_mode = test_config.get('check_mode', True)
            self.job_deadline = test_config.get('job_deadline_s', JOB_DEADLINE_S)
            self._clock = time.monotonic
            self._next_deadline_check = 0
            self._stalled_workers = set()
            # When/if a client disconnects we'll put any unfinished work in here,
            # get_next_job() will return work from here as well.
            self._work_to_requeue = []
            self._incoming_message_queue = queue.Queue()
            self._outgoing_message_queue = queue.Queue()
            self._collector = Collector()
            self.logger.info("Starting Async Server....")
            self._server_thread = AsyncControllerServer(self.logger, self.stop_event, self._incoming_message_queue,
                                                        self._outgoing_message_queue, port=port)
            self._server_thread.start()
        except BaseException:
            self.logger.exception("Controller initialisation failed")
            stop_event.set()
            raise

    @property
    def dir_tree(self):
        return self._dir_tree

    @property
    def incoming_queue(self):
        return self._incoming_message_queue

    @property
    def outgoing_queue(self):
        return self._outgoing_message_queue

    def _verify_jobs(self, entries):
        """Re-read every file of an expected-state list once, then wait for all the results."""
        for entry in entries:
            while self._work_to_requeue:
                yield self._work_to_requeue.pop()
            yield Job({'action': 'read', 'data': old_data_read(entry)})
        while not self.stop_event.is_set() and (self._work_to_requeue or any(self.client_workers.values())):
            if self._work_to_requeue:
                yield self._work_to_requeue.pop()
            self._process_incoming_messages(wait=DISPATCH_WAIT_S)
            self._check_deadlines()

    @property
    def get_next_job(self):
        if self._verify_entries is not None:
            yield from self._verify_jobs(self._verify_entries)
            return
        while not self.stop_event.is_set():
            action = weighted_choice(self.file_operations)
            io_type = weighted_choice(self.io_types)
            if self._work_to_requeue:
                yield self._work_to_requeue.pop()
            request_data = request_action(action, self.logger, self._dir_tree, io_type=io_type)
            if not request_data:
                # e.g. at start only mkdir can build a job and one is in flight: its result must get processed
                blocked = all(d.blocked for d in self._dir_tree.active)
                self._process_incoming_messages(wait=BLOCKED_WAIT_S if blocked else 0)
                self._check_deadlines()
                continue
            job = Job({'action': action, 'data': request_data}, involved(self._dir_tree, request_data))
            self._dir_tree.hold(job.held)
            if self._journal:
                self._journal.record(job.id, action, request_data)
            yield job

    def collect_message_stats(self, incoming_message):
        self.test_stats['total'] += 1
        self.test_stats[incoming_message['result']]['total'] += 1
        self.test_stats[incoming_message['result']][incoming_message['action']] += 1

    def _get_next_worker_id(self):
        """Return the id of the next worker available to process work. Note
        that this will return None if no clients are available.
        """
        candidates = [(w, work) for w, work in self.client_workers.items() if w not in self._stalled_workers]
        if candidates:
            worker_id, work = min(candidates, key=lambda x: len(x[1]))
            if len(work) < self.max_jobs_per_worker:
                return worker_id
        # No worker is available. Our caller will have to handle this.
        return None

    def _check_deadlines(self):
        """A worker whose oldest job is past the deadline is reported once and gets no new work until all its
        overdue jobs have finished. Its jobs stay pending: a late result is still processed normally."""
        now = self._clock()
        if now < self._next_deadline_check:
            return
        self._next_deadline_check = now + DEADLINE_CHECK_INTERVAL_S
        for worker_id, work in self.client_workers.items():
            overdue = [job for job in work.values() if now - job.sent_at > self.job_deadline]
            if overdue and worker_id not in self._stalled_workers:
                self._stalled_workers.add(worker_id)
                oldest = min(overdue, key=lambda job: job.sent_at)
                self.logger.error(
                    f"[{worker_id}]: {len(overdue)} job(s) outstanding for more than {self.job_deadline}s, oldest "
                    f"{oldest.work['action']} {oldest.work['data'].get('target')} sent {now - oldest.sent_at:.0f}s "
                    f"ago: hung operation or dead worker, no new work for it")
                self._record_critical()
            elif not overdue and worker_id in self._stalled_workers:
                self._stalled_workers.discard(worker_id)
                self.logger.warning(f"[{worker_id}]: overdue jobs finished, giving it work again")

    def _record_critical(self):
        self.critical_errors += 1
        if self._strict:
            self.logger.error("Strict mode: stopping on critical error")
            self.stop_event.set()

    def _handle_worker_message(self, worker_id, message):
        """Handle a message from the worker identified by worker_id.

        {'message': 'connect', 'protocol': PROTOCOL_VERSION}
        {'message': 'disconnect'}
        {'message': 'job_done', 'job_id': 'xxx', 'result': 'yyy'}
        """
        if message['message'] == 'connect':
            if message.get('protocol') != PROTOCOL_VERSION:
                self.logger.error(f"[{worker_id}]: protocol {message.get('protocol')}, controller speaks "
                                  f"{PROTOCOL_VERSION}: stale client deployment, no work for it")
                self._record_critical()
                return
            assert worker_id not in self.client_workers
            self.client_workers[worker_id] = {}
            self.logger.info(f'[{worker_id}]: connect')
        elif message['message'] == 'disconnect':
            # Remove the worker so no more work gets added, and put any
            # remaining work into _work_to_requeue
            remaining_work = self.client_workers.pop(worker_id, {})
            self._stalled_workers.discard(worker_id)
            self._work_to_requeue.extend(remaining_work.values())
            if self._journal:
                for job_id in remaining_work:
                    self._journal.requeued(job_id, worker_id)
            self.logger.info(f'[{worker_id}]: disconnect, {len(remaining_work)} jobs re-queued')
        elif message['message'] == 'job_done':
            result = message['result']
            job = self.client_workers.get(worker_id, {}).pop(message['job_id'], None)
            if job is None:
                self.logger.warning(f"[{worker_id}]: result for unknown job {message['job_id']} dropped")
                return
            self._process_results(worker_id, job, result)
        else:
            raise Exception(f"Unknown message: {message['message']}")

    def _process_results(self, worker_id, job, incoming_message):
        """
        Result message format:
        Success message format: {'result', 'action', 'target', 'data{}', 'timestamp'}
        Failure message format: {'result', 'action', 'error_code', 'error_message', 'target', 'linenumber', 'timestamp',
         'data{}'}
        """
        formatted_message = helpers.message_to_pretty_string(incoming_message)
        self.logger.debug(f'[{worker_id}]: finished {job.id}, result: {formatted_message}')
        if self._journal:
            self._journal.result(job.id, worker_id, helpers.names_counted(incoming_message))
        self.collect_message_stats(incoming_message)
        try:
            is_critical = response_action(self.logger, incoming_message, self.dir_tree, job.work['data'])
        except Exception:
            self.logger.exception(f"[{worker_id}]: failed to process result of job {job.id}: {formatted_message}")
            is_critical = True
        self.dir_tree.release(job.held)
        if is_critical:
            self._record_critical()

    def _process_incoming_messages(self, wait=0):
        """Handle every queued worker message; with `wait`, first block up to that many seconds for one."""
        try:
            if wait:
                self._handle_worker_message(*self._incoming_message_queue.get(timeout=wait))
            while True:
                self._handle_worker_message(*self._incoming_message_queue.get_nowait())
        except queue.Empty:
            pass

    def run(self):
        while not self.clients_ready_event.is_set() and not self.stop_event.is_set():
            self.logger.info("Waiting for all clients to start...")
            time.sleep(1)

        try:
            for job in self.get_next_job:
                next_worker_id = None

                while next_worker_id is None and not self.stop_event.is_set():
                    # First check if there are any worker messages to process. We
                    # do this while checking for the next available worker so that
                    # if it takes a while to find one we're still processing
                    # incoming messages.
                    self._process_incoming_messages()
                    self._collector.maybe_report(self)
                    self._check_deadlines()
                    next_worker_id = self._get_next_worker_id()
                    if not next_worker_id:  # every worker is full: the next result frees one
                        self._process_incoming_messages(wait=DISPATCH_WAIT_S)
                if next_worker_id is None:
                    break
                job.sent_at = self._clock()
                self.client_workers[next_worker_id][job.id] = job
                self._outgoing_message_queue.put((next_worker_id, job.id, job.work))
        except KeyboardInterrupt:
            pass
        finally:
            self.stop_event.set()
            self._shutdown()

    def _report_in_flight(self):
        """Jobs without a result at shutdown, oldest first. Most were sent just before the end; old ones are hung
        operations the deadline has not caught yet (lab, 10:17: 129 jobs, the oldest sent 3 minutes before)."""
        now = self._clock()
        jobs = sorted(((job, w) for w, work in self.client_workers.items() for job in work.values()),
                      key=lambda job_worker: job_worker[0].sent_at)
        for job, worker_id in jobs[:IN_FLIGHT_REPORTED]:
            self.logger.warning(f"[{worker_id}]: no result at shutdown for {job.work['action']} "
                                f"{job.work['data'].get('target')}, sent {now - job.sent_at:.0f}s before")
        return len(jobs)

    def _shutdown(self):
        self._server_thread.join(timeout=THREAD_JOIN_TIMEOUT)
        if self._server_thread.is_alive():
            self.logger.warning(f"Thread {self._server_thread.name} did not stop within {THREAD_JOIN_TIMEOUT}s")
        self._process_incoming_messages()
        in_flight = self._report_in_flight()
        if self._journal:
            self._journal.close()
            if self._verify_entries is None:
                path = self._journal.path.replace('journal_', 'expected_state_')
                entries = list(self._dir_tree.expected_state())
                with open(path, 'w') as f:
                    f.writelines(json.dumps(entry) + '\n' for entry in entries)
                self.logger.info(f"Expected state of {len(entries)} files written to {path}; "
                                 f"re-check with --verify {path}")
        self._check_read_coverage()
        checks, links, scrub = self._dir_tree.read_checks, self._dir_tree.link_checks, self._dir_tree.scrub_checks
        self.logger.info(
            f"Run summary: {self.test_stats['total']} operations, "
            f"{self.test_stats['success']['total']} succeeded, {self.test_stats['failed']['total']} failed, "
            f"{self.critical_errors} critical errors; successful reads: {checks['verified']} verified, "
            f"{checks['verified_empty']} verified empty, {checks['skipped']} not verified; "
            f"{self._dir_tree.listed_names_checked} listed names checked; inode checked "
            f"{self._dir_tree.observed_checks['inode']} times, size {self._dir_tree.observed_checks['size']}, "
            f"mode {self._dir_tree.observed_checks['mode']}, xattr {self._dir_tree.observed_checks['xattr']}, "
            f"link count {self._dir_tree.observed_checks['nlink']} (hard-linked "
            f"{self._dir_tree.observed_checks['shared nlink']}), against renamed-away inodes "
            f"{self._dir_tree.observed_checks['renamed away']}; "
            f"tolerated with unknown cause: {dict(self._dir_tree.tolerated) or 'none'}; "
            f"{self._dir_tree.old_data_checked} reads of old data; {scrub['regions']} regions scrubbed "
            f"({scrub['with_data']} holding data, {scrub['stamps']} stamps); symlinks read {links['text']} times, "
            f"resolved to a file {links['file']}, a directory {links['dir']}, nothing (dangling) {links['dangling']}; "
            f"through symlinks: {links['read via']} reads, {links['write via']} writes, "
            f"{links['truncate via']} truncates; "
            f"{in_flight} jobs without a result")

    def _check_read_coverage(self):
        """A run that verifies (almost) no data must not pass just because it found no corruption."""
        checks = self._dir_tree.read_checks
        reads = sum(checks.values())
        if reads >= MIN_READS_TO_JUDGE and checks['verified'] < self.min_verified_read_ratio * reads:
            self.logger.error(
                f"Only {checks['verified']} of {reads} successful reads verified non-empty data, below the "
                f"minimum ratio {self.min_verified_read_ratio}: the run checked too little to pass")
            self.critical_errors += 1


class AsyncControllerServer(Thread):
    """
    Owns the client-facing ROUTER socket: forwards client messages to the incoming queue and jobs from the outgoing
    queue to clients. A single thread does both because ZMQ sockets must not be shared between threads.
    """
    def __init__(self, logger, stop_event, incoming_queue, outgoing_queue, port=CTRL_MSG_PORT,
                 bind_address="tcp://*"):
        super(AsyncControllerServer, self).__init__(name="AsyncControllerServer", daemon=True)
        self._stop_event = stop_event
        self._logger = logger
        self._incoming_queue = incoming_queue
        self._outgoing_queue = outgoing_queue
        self._endpoint = f"{bind_address}:{port}"

    def run(self):
        self._logger.info(f"Async Controller Server thread {self.name} started on {self._endpoint}")
        context = zmq.Context()
        frontend = context.socket(zmq.ROUTER)
        frontend.setsockopt(zmq.LINGER, 0)
        try:
            frontend.bind(self._endpoint)
            poller = zmq.Poller()
            poller.register(frontend, zmq.POLLIN)
            while not self._stop_event.is_set():
                timeout = 0 if not self._outgoing_queue.empty() else POLL_TIMEOUT_MS
                if poller.poll(timeout):
                    self._receive(frontend)
                self._send(frontend)
        except Exception as generic_error:
            self._logger.exception(f"Async Controller Server failed: {generic_error}")
            self._stop_event.set()
        finally:
            frontend.close()
            context.term()
            self._logger.info("Async Controller Server stopped")

    def _receive(self, frontend):
        for _ in range(IO_BATCH):
            try:
                frames = frontend.recv_multipart(zmq.NOBLOCK)
            except zmq.Again:
                return
            try:
                worker_id, message = frames
                self._incoming_queue.put((worker_id, json.loads(message.decode('utf8'))))
            except ValueError as bad_message:
                self._logger.error(f"Dropping malformed client message {frames!r}: {bad_message}")

    def _send(self, frontend):
        for _ in range(IO_BATCH):
            try:
                worker_id, job_id, job_work = self._outgoing_queue.get_nowait()
            except queue.Empty:
                return
            frontend.send_multipart([worker_id, json.dumps((job_id, job_work)).encode('utf8')])
