import base64
import hashlib
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi import FastAPI
from fastapi.testclient import TestClient

from customer_comms_queue import Queue
from customer_comms_ui import WEBHOOK, install_customer_comms


class CommunicationsRoutes(unittest.TestCase):
    def test_editor_fails_closed(self):
        app = FastAPI()
        install_customer_comms(app, lambda r: r.headers.get("test-user"), True)
        with patch.dict(os.environ, {}, clear=True), TestClient(app) as client:
            self.assertEqual(client.get("/customer-communications").status_code, 404)
            os.environ.update(CUSTOMER_COMMS_ENABLED="1", RENDER_SERVICE_ID="test",
                              CUSTOMER_COMMS_SERVICE_ID="test", CUSTOMER_COMMS_ALLOWLIST="editor@example.com")
            self.assertEqual(client.get("/customer-communications").status_code, 403)
            response = client.get("/customer-communications", headers={"test-user": "editor@example.com"})
            self.assertEqual(response.status_code, 200)
            self.assertIn("no-store", response.headers["Cache-Control"])
            self.assertIn('sandbox tabindex', response.text)
            os.environ["CUSTOMER_COMMS_SERVICE_ID"] = "other"
            self.assertEqual(client.get("/customer-communications").status_code, 404)

    def test_webhook_and_report(self):
        private = ec.generate_private_key(ec.SECP256R1())
        public = base64.b64encode(private.public_key().public_bytes(
            serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)).decode()
        app = FastAPI()
        install_customer_comms(app, lambda r: r.headers.get("test-user"), True)
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "CUSTOMER_COMMS_ENABLED": "1", "RENDER_SERVICE_ID": "test",
            "CUSTOMER_COMMS_SERVICE_ID": "test", "CUSTOMER_COMMS_ALLOWLIST": "editor@example.com",
            "CUSTOMER_COMMS_WEBHOOK_PUBLIC_KEY": public, "CUSTOMER_COMMS_DATA_DIR": directory,
        }, clear=True), TestClient(app) as client:
            queue = Queue(Path(directory) / "campaigns.sqlite")
            snapshot = json.dumps({"sender": "sender@example.com", "recipients": [
                {"row": 1, "email": "recipient@example.com", "privacy_type": "A"}],
                "variants": {"A": {"subject": "Test", "text": "Test", "html": "<p>Test</p>"}}})
            digest = hashlib.sha256(snapshot.encode()).hexdigest()
            cid = queue.stage(snapshot, digest, "editor")
            queue.approve(cid, digest, "editor", confirmed=True)
            attempt, payload = queue.claim()
            mid = payload["personalizations"][0]["custom_args"]["moogle_message_id"]
            queue.finish(attempt, 202)
            now = int(time.time())
            body = json.dumps([
                {"event": event, "timestamp": ts, "moogle_message_id": mid,
                 "email": "recipient@example.com", "sg_event_id": event}
                for event, ts in (("delivered", now), ("deferred", now - 1))
            ]).encode()
            signature = private.sign(str(now).encode() + body, ec.ECDSA(hashes.SHA256()))
            headers = {"X-Twilio-Email-Event-Webhook-Signature": base64.b64encode(signature).decode(),
                       "X-Twilio-Email-Event-Webhook-Timestamp": str(now)}
            self.assertEqual(client.post(WEBHOOK, content=body).status_code, 400)
            self.assertEqual(client.post(WEBHOOK, content=body + b" ", headers=headers).status_code, 400)
            for _ in range(2):
                self.assertEqual(client.post(WEBHOOK, content=body, headers=headers).status_code, 204)
            with queue.tx() as db:
                self.assertEqual(db.execute("SELECT count(*) FROM delivery_event").fetchone()[0], 2)
            url = f"/api/customer-communications/{cid}/delivery.csv"
            self.assertEqual(client.get(url).status_code, 403)
            report = client.get(url, headers={"test-user": "editor@example.com"})
            self.assertIn("1,accepted,delivered", report.text)
            self.assertNotIn("recipient@example.com", report.text)
