"""
Collector service provides methods for collection of test runtime results results and storing results

2017 - samuels(c)
"""
import time

from logger import server_logger

STATS_INTERVAL = 60


class Collector:
    """Logs runtime stats every `interval` seconds. Called from the controller thread, so it reads the controller's
    state directly instead of racing with it from another thread."""
    def __init__(self, interval=STATS_INTERVAL, clock=time.monotonic):
        self.logger = server_logger.StatsLogger('__Collector__').logger
        self.interval = interval
        self._clock = clock
        self._next_report = clock() + interval

    def maybe_report(self, controller):
        now = self._clock()
        if now < self._next_report:
            return False
        self._next_report = now + self.interval
        self.report(controller)
        return True

    def report(self, controller):
        test_stats = controller.test_stats
        dir_tree = controller.dir_tree
        workers = controller.client_workers
        self.logger.info("############################")
        self.logger.info("#### Test Runtime Stats ####")
        self.logger.info("############################")
        self.logger.info(f"Total file operations executed: {test_stats['total']}")
        self.logger.info(f"Total file operations succeeded: {test_stats['success']['total']}")
        self.logger.info(f"Total file operations failed: {test_stats['failed']['total']}")
        self.logger.info(f"Critical errors: {controller.critical_errors}")
        checks = controller.dir_tree.read_checks
        self.logger.info(f"Successful reads: {checks['verified']} verified, {checks['verified_empty']} verified empty, "
                         f"{checks['skipped']} not verified")
        self.logger.info("=== Successful operations stats ===")
        for k, v in test_stats['success'].items():
            if k != 'total':
                self.logger.info(f"{k}: {v}")
        self.logger.info("=== Failed operations stats ===")
        for k, v in test_stats['failed'].items():
            if k != 'total':
                self.logger.info(f"{k}: {v}")
        self.logger.info("############################")
        self.logger.info("#### Dir Tree Stats     ####")
        self.logger.info("############################")
        self.logger.info(f"NIDs: {len(dir_tree.nids)} SYNCED_DIRS: {len(dir_tree.synced_nodes)}")
        dirs = [dir_tree.get_dir_by_name(name).data for name in dir_tree.synced_nodes.values()]
        files = [f for d in dirs for f in d.files_dict.values()]
        self.logger.info(f"Tracked files: {len(files)}, of which removed names: {sum(f.gone for f in files)}")
        self.logger.info(f"Incoming messages queue: {controller.incoming_queue.qsize()}")
        self.logger.info(f"Outgoing messages queue: {controller.outgoing_queue.qsize()}")
        self.logger.info(f"Total workers: {len(workers)}")
        self.logger.info(f"Total work items: {sum(len(work) for work in workers.values())}")
