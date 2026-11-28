"""
Append-only operation journal: one JSON line per dispatched request, result and re-queued job.
"""
import datetime
import json
import os
import time


class OperationJournal:
    def __init__(self, output_dir="logs"):
        os.makedirs(output_dir, exist_ok=True)
        ts = time.strftime("%Y-%m-%d_%H%M%S")
        self._path = os.path.join(output_dir, f"journal_{ts}.jsonl")
        self._fh = open(self._path, "a")

    @property
    def path(self):
        return self._path

    def _write(self, event, job_id, **fields):
        entry = {"ts": datetime.datetime.now().strftime("%Y/%m/%d %H:%M:%S.%f")[:-3], "event": event,
                 "job_id": job_id, **fields}
        self._fh.write(json.dumps(entry, default=str) + "\n")
        self._fh.flush()

    def record(self, job_id, action, data):
        self._write("request", job_id, action=action, data=data)

    def result(self, job_id, worker_id, message):
        self._write("result", job_id, worker=worker_id, message=message)

    def requeued(self, job_id, worker_id):
        self._write("requeued", job_id, worker=worker_id)

    def close(self):
        self._fh.close()
