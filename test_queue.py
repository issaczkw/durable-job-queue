import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from job_queue import JobQueue


class JobQueueTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.now = 0
        self.queue = JobQueue(Path(folder.name) / "jobs.db", clock=lambda: self.now)

    def test_expired_worker_cannot_overwrite_new_result(self):
        self.queue.enqueue({"text": "one"})
        old_id, old_token, _ = self.queue.claim(lease_seconds=1)
        self.now = 2
        new_id, new_token, _ = self.queue.claim()
        self.assertEqual(old_id, new_id)
        self.assertFalse(self.queue.finish(old_id, old_token, result="stale"))
        self.assertTrue(self.queue.finish(new_id, new_token, result="current"))
        self.assertEqual(self.queue.jobs()[0]["state"], "done")

    def test_retry_waits_then_dead_letters(self):
        self.queue.enqueue({}, max_attempts=2)
        job_id, token, _ = self.queue.claim()
        self.queue.finish(job_id, token, error="invalid payload")
        self.assertIsNone(self.queue.claim())
        self.now = 1
        job_id, token, _ = self.queue.claim()
        self.queue.finish(job_id, token, error="invalid payload")
        self.assertEqual(self.queue.jobs()[0]["state"], "dead")

    def test_competing_claims_only_lease_once(self):
        self.queue.enqueue({})
        with ThreadPoolExecutor(2) as pool:
            claims = list(pool.map(lambda _: self.queue.claim(), range(2)))
        self.assertEqual(sum(claim is not None for claim in claims), 1)
