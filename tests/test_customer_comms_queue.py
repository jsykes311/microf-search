import json
import tempfile
import time
import unittest
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from customer_comms import authorized
from customer_comms_queue import Queue


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "queue.sqlite"
        self.q = Queue(self.path)
        recipients = [{"row": n, "email": "one@example.com", "privacy_type": "A"} for n in (1, 2)]
        snapshot = json.dumps({"sender": "sender@example.com", "recipients": recipients,
                               "variants": {"A": {"subject": "Test", "text": "Test", "html": "<p>Test</p>"}}})
        self.digest = sha256(snapshot.encode()).hexdigest()
        self.id = self.q.stage(snapshot, self.digest, "operator")

    def approve(self):
        self.q.approve(self.id, self.digest, "operator", confirmed=True)

    def test_approval_required_and_snapshot_bound(self):
        self.assertIsNone(self.q.claim())
        for digest, confirmed in ((self.digest, False), ("bad", True)):
            with self.assertRaises(ValueError):
                self.q.approve(self.id, digest, "operator", confirmed=confirmed)
        self.assertIsNone(self.q.claim())

    def test_pause_resume_and_shared_address(self):
        self.approve()
        self.q.pause(self.id, "operator")
        self.assertIsNone(self.q.claim())
        self.q.pause(self.id, "operator", resume=True)
        attempt, payload = self.q.claim()
        self.assertEqual(len(payload["personalizations"]), 1)
        self.assertIsNone(self.q.claim())
        self.q.pause(self.id, "operator")
        self.q.finish(attempt, 202)
        self.assertIsNone(self.q.claim())
        self.q.pause(self.id, "operator", resume=True)
        second, _ = self.q.claim()
        self.q.finish(second, 202)
        self.assertEqual(self.q.counts(self.id), {"accepted": 2})
        self.assertIsNone(self.q.claim())

    def test_interrupted_or_ambiguous_request_never_replays(self):
        self.approve()
        self.q.claim()
        restarted = Queue(self.path)
        restarted.recover_on_startup()
        self.assertIsNone(restarted.claim())
        self.assertEqual(restarted.counts(self.id), {"uncertain": 1, "queued": 1})
        with self.assertRaises(ValueError):
            restarted.pause(self.id, "operator", resume=True)
        self.assertIsNone(restarted.claim())

    def test_429_is_requeued_with_delay(self):
        self.approve()
        attempt, first = self.q.claim()
        now = int(time.time())
        with patch("customer_comms_queue.time.time", return_value=now):
            self.q.finish(attempt, 429, retry_after=100)
        self.assertEqual(self.q.counts(self.id), {"queued": 2})
        restarted = Queue(self.path)
        with patch("customer_comms_queue.time.time", return_value=now + 99):
            self.assertIsNone(restarted.claim())
        with patch("customer_comms_queue.time.time", return_value=now + 100):
            next_attempt, second = restarted.claim()
            self.assertEqual(first["personalizations"], second["personalizations"])
            restarted.finish(next_attempt, 202)
            retry, payload = restarted.claim()
            self.assertNotEqual(payload["personalizations"], first["personalizations"])
            restarted.finish(retry, 202)
            self.assertIsNone(restarted.claim())

    def test_authorization_fails_closed(self):
        good = dict(enabled=True, service="prod", target="prod", identity_ready=True,
                    allowlist="operator@example.com")
        self.assertTrue(authorized("operator@example.com", **good))
        for key, bad in (("enabled", False), ("service", ""), ("target", "other"),
                         ("identity_ready", False), ("allowlist", "")):
            self.assertFalse(authorized("operator@example.com", **(good | {key: bad})))
        self.assertFalse(authorized(None, **good))
        self.assertFalse(authorized("other@example.com", **good))
