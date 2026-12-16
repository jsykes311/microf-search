import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from customer_comms_queue import Queue


class RetentionAndReconciliationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.queue = Queue(Path(tmp.name) / "test.sqlite")
        self.owner = "owner@example.test"
        self.now = 100 * 86400

    def stage(self, label, n=2):
        snapshot = json.dumps({"sender": "sender@example.test", "recipients": [
            {"row": i, "email": f"person{i}@example.test", "privacy_type": "A"}
            for i in range(1, n + 1)
        ], "variants": {"A": {"subject": label, "text": label, "html": "<p>Test</p>"}}})
        digest = hashlib.sha256(snapshot.encode()).hexdigest()
        return self.queue.stage(snapshot, digest, self.owner), digest

    def test_uncertain_evidence_and_explicit_close_never_requeue(self):
        campaign, digest = self.stage("uncertain", 3)
        self.queue.approve(campaign, digest, self.owner, confirmed=True)
        attempt, payload = self.queue.claim()
        self.queue.finish(attempt, None)
        mid = payload["personalizations"][0]["custom_args"]["moogle_message_id"]
        self.queue.record_delivery([("signed-example", "bounce", self.now, mid)])
        with self.assertRaises(LookupError):
            self.queue.reconcile_uncertain(campaign, "other@example.test")
        result = self.queue.reconcile_uncertain(campaign, self.owner)
        self.assertEqual(result, {"evidenced": 1, "closed_unknown": 0})
        self.assertEqual(self.queue.counts(campaign), {"accepted": 1, "uncertain": 2})
        self.assertIsNone(self.queue.claim())
        with self.assertRaises(ValueError):
            self.queue.pause(campaign, self.owner, resume=True)
        with self.assertRaises(ValueError):
            self.queue.reconcile_uncertain(campaign, self.owner, close_unverified=True, reference="invalid")
        self.assertEqual(self.queue.reconcile_uncertain(campaign, self.owner,
                         close_unverified=True, reference="OPS-123")["closed_unknown"], 2)
        self.assertEqual(self.queue.counts(campaign), {"accepted": 1, "closed_unknown": 2})
        self.assertEqual(self.queue.campaign_review(campaign, self.owner)["state"], "finished")
        self.assertIsNone(self.queue.claim())
        late_mid = payload["personalizations"][1]["custom_args"]["moogle_message_id"]
        self.queue.record_delivery([("late-signed", "delivered", self.now+1, late_mid)])
        late = [r for r in self.queue.delivery_report(campaign) if r["message_id"] == late_mid][0]
        self.assertEqual((late["submission"],late["delivery"]), ("closed_unknown","delivered"))

    def test_retention_dry_run_archive_and_holds(self):
        with patch("customer_comms_queue.time.time", return_value=86400):
            reviewed, digest = self.stage("old abandoned review")
            self.queue.save_workspace("stale@example.test", 0, {"demo":"synthetic"})
            self.queue.save_workspace(self.owner, 0, {"demo":"held"})
            done, done_digest = self.stage("old finished")
            held, held_digest = self.stage("old uncertain")
            pending_test, _ = self.stage("old uncertain internal test")
            self.queue.reserve_test(pending_test, self.owner, "A")
            self.queue.approve(done, done_digest, self.owner, confirmed=True)
            attempt, _ = self.queue.claim()
            self.queue.finish(attempt, 202)
            self.queue.approve(held, held_digest, self.owner, confirmed=True)
            attempt, _ = self.queue.claim()
            self.queue.finish(attempt, None)
        policy = {"workspace_days": 30, "campaign_days": 60, "now": self.now}
        self.assertEqual(self.queue.retention(**policy), {"workspaces":1,"campaigns":2,"applied":False})
        self.assertEqual(self.queue.campaign_review(reviewed, self.owner)["state"], "review")
        self.assertEqual(self.queue.retention(**policy, apply=True)["campaigns"], 2)
        self.assertEqual(self.queue.workspace("stale@example.test"), (2, {}))
        self.assertEqual(self.queue.workspace(self.owner)[1], {"demo":"held"})
        archived = self.queue.campaign_review(reviewed, self.owner)
        self.assertEqual(archived["digest"], digest)
        self.assertEqual(archived["state"], "archived")
        self.assertEqual(archived["recipients"], [])
        self.assertFalse(self.queue.delivery_report(reviewed))
        self.assertEqual(self.queue.campaign_review(done, self.owner)["archive"]["submission_counts"],
                         {"accepted": 2})
        self.assertEqual(self.queue.campaign_review(held, self.owner)["state"], "paused")
        self.assertEqual(self.queue.campaign_review(pending_test, self.owner)["state"], "review")
        self.assertEqual(self.queue.retention(**policy, apply=True)["campaigns"], 0)
