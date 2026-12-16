import unittest

from customer_comms import approved_snapshot, review_csv, sendgrid_payload


class AudienceTests(unittest.TestCase):
    def setUp(self):
        self.rows, self.stats = review_csv(
            b"email,account,opt_out,privacy_type\na@example.com,1,N,A\n"
            b"A@example.com,2,Y,B\nb@example.com,3,N,A\nbad,4,N,A\n",
            {k: k for k in ("email", "account", "opt_out", "privacy_type")},
            opted_in=["N"], opted_out=["Y"],
        )
        self.message = {"subject": "Notice", "text": "Notice", "html": "<p>Notice</p>"}

    def test_rows_and_conflict_preserved(self):
        self.assertEqual(len(self.rows), 4)
        self.assertEqual(self.stats["conflicted_addresses"], 1)
        self.assertEqual(self.stats["duplicate_rows"], 2)
        self.assertEqual(self.stats["invalid"], 1)

    def test_conflict_must_be_explicitly_held(self):
        for mapping in ({}, {"a@example.com": [1]}):
            with self.assertRaises(ValueError):
                approved_snapshot(self.rows, mapping, {"A": self.message}, "from@example.com")
        payload, digest = approved_snapshot(
            self.rows, {"a@example.com": []}, {"A": self.message}, "from@example.com")
        self.assertIn("b@example.com", payload)
        self.assertNotIn("a@example.com", payload)
        self.assertEqual(len(digest), 64)

    def test_sandbox_default_and_private_envelopes(self):
        payload = sendgrid_payload("from@example.com", self.message, [
            {"email": "a@example.com", "message_id": "opaque-id"},
            {"email": "b@example.com", "message_id": "another-id"},
        ])
        self.assertTrue(payload["mail_settings"]["sandbox_mode"]["enable"])
        self.assertEqual([len(x["to"]) for x in payload["personalizations"]], [1, 1])
        self.assertFalse(any("bypass" in k for k in payload["mail_settings"]))


if __name__ == "__main__":
    unittest.main()
