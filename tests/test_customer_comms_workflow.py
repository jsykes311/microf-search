import os
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from customer_comms_ui import install_customer_comms


class WorkflowTests(unittest.TestCase):
    def test_draft_audience_test_and_approval(self):
        app = FastAPI()
        install_customer_comms(app, lambda r: r.headers.get("test-user"), True)
        base = "/api/customer-communications"
        headers = {"test-user": "editor@example.com", "origin": "https://test.example.com"}
        msg = {"subject": "Notice", "text": "Notice", "html": "<p>Notice</p>"}
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "CUSTOMER_COMMS_ENABLED": "1", "RENDER_SERVICE_ID": "test",
            "CUSTOMER_COMMS_SERVICE_ID": "test", "CUSTOMER_COMMS_DATA_DIR": directory,
            "RENDER_EXTERNAL_URL": "https://test.example.com",
            "CUSTOMER_COMMS_ALLOWLIST": "editor@example.com,other@example.com",
            "CUSTOMER_COMMS_SENDER": "sender@example.com", "SENDGRID_API_KEY": "synthetic",
            "CUSTOMER_COMMS_TEST_ALLOWLIST": "tester@microf.com",
        }, clear=True), patch("customer_comms_workflow.submit", AsyncMock(return_value=(202, 0))) as submit, TestClient(app) as client:
            def post(path, **body):
                return client.post(base + path, json=body, headers=headers)
            def get(path, identity="editor@example.com"):
                return client.get(base + path, headers={"test-user": identity})
            self.assertEqual(client.post(base + "/workspace", json={}, headers={
                **headers, "origin": "https://other.example.com"}).status_code, 403)
            self.assertEqual(post("/workspace", revision=0, draft=msg,
                                  design={"blocks":[{"kind":"script","text":"","url":""}],"autoText":True}).status_code,422)
            design = {"blocks":[{"kind":"heading","text":"Notice","url":""}],"autoText":True}
            self.assertEqual(post("/workspace", revision=0, draft=msg, design=design).json()["revision"], 1)
            self.assertEqual(post("/workspace", revision=0, draft=msg).status_code, 422)
            self.assertEqual(get("/workspace").json()["draft"], msg)
            self.assertEqual(get("/workspace").json()["design"], design)
            sample = 'Email,"Account, ID",Opt,Type\nprivate@example.test,001,N,A\nother@example.test,002,,B\n'
            schema = post("/audience/inspect", csv=sample)
            self.assertEqual(schema.json()["headers"], ["Email","Account, ID","Opt","Type"])
            flags = post("/audience/inspect", csv=sample, preference_column="Opt")
            self.assertEqual(flags.json()["flags"], [{"value":"n","count":1}])
            self.assertEqual(flags.json()["blanks"], 1)
            self.assertNotIn("private@example.test", flags.text)
            self.assertNotIn("draft", get("/workspace", "other@example.com").json())
            imported = post("/audience", revision=1, csv=(
                "Email,Account,Opt,Type\na@example.com,1,N,A\nb@example.com,2,N,B\n"
                "shared@example.com,3,N,A\nshared@example.com,4,Y,B\n"
            ), mapping={"email": "Email", "account": "Account", "opt_out": "Opt", "privacy_type": "Type"},
                opted_in=["N"], opted_out=["Y"]).json()
            self.assertEqual(imported["summary"]["conflicted_addresses"], 1)
            self.assertEqual(get("/workspace").headers["cache-control"], "no-store")
            self.assertEqual(post("/stage", revision=2, variants={"A": msg, "B": msg},
                                  decisions={"shared@example.com": [3]}, no_attachments_required=True).status_code, 422)
            self.assertEqual(post("/stage", revision=2, variants={"A": msg, "B": msg},
                                  decisions={"shared@example.com": []}).status_code, 422)
            campaign = post("/stage", revision=2, variants={"A": msg, "B": msg},
                            decisions={"shared@example.com": []}, no_attachments_required=True).json()["campaign"]
            path = "/review/" + campaign
            review = get(path).json()
            self.assertEqual(len(review["recipients"]), 2)
            self.assertEqual(get(path, "other@example.com").status_code, 404)
            approval = {"digest": review["digest"], "confirm": True}
            self.assertEqual(post(path + "/approve", **approval).status_code, 422)
            self.assertEqual(post(path + "/test", variant="A", recipient="tester@microf.com", confirm=True).status_code, 403)
            os.environ["CUSTOMER_COMMS_INTERNAL_TEST_ENABLED"] = "1"
            os.environ["CUSTOMER_COMMS_REVIEW_ONLY"] = "1"
            self.assertEqual(post(path + "/test", variant="A", recipient="tester@microf.com", confirm=True).status_code, 403)
            self.assertEqual(post(path + "/approve", **approval).status_code, 403)
            self.assertEqual(submit.await_count, 0)
            os.environ.pop("CUSTOMER_COMMS_REVIEW_ONLY")
            self.assertEqual(post(path + "/test", variant="A", recipient="a@example.com", confirm=True).status_code, 403)
            self.assertEqual(post(path + "/test", variant="A", recipient="tester@microf.com", confirm=False).status_code, 422)
            self.assertEqual(post(path + "/test", variant="A", recipient="tester@microf.com", confirm=True).json()["state"], "accepted")
            self.assertEqual(post(path + "/test", variant="A", recipient="tester@microf.com", confirm=True).status_code, 422)
            self.assertEqual(post(path + "/approve", **approval).status_code, 422)
            submit.return_value = (None, 0)
            self.assertEqual(post(path + "/test", variant="B", recipient="tester@microf.com", confirm=True).json()["state"], "uncertain")
            self.assertEqual(post(path + "/test", variant="B", recipient="tester@microf.com", confirm=True).status_code, 422)
            self.assertEqual(post(path + "/approve", **approval).status_code, 422)
            self.assertEqual(submit.await_count, 2)
            for call in submit.await_args_list:
                self.assertEqual(call.args[0]["personalizations"][0]["to"], [{"email": "tester@microf.com"}])
            # Stage a different snapshot and complete both tests to exercise actual approval.
            msg["subject"] = "Revised notice"
            campaign = post("/stage", revision=2, variants={"A": msg, "B": msg},
                            decisions={"shared@example.com": []}, no_attachments_required=True).json()["campaign"]
            path = "/review/" + campaign
            submit.return_value = (202, 0)
            for variant in ("A", "B"):
                self.assertEqual(post(path + "/test", variant=variant,
                                      recipient="tester@microf.com", confirm=True).status_code, 200)
            digest = get(path).json()["digest"]
            self.assertEqual(post(path + "/approve", digest=digest, confirm=False).status_code, 422)
            self.assertEqual(post(path + "/approve", digest="wrong", confirm=True).status_code, 422)
            self.assertEqual(post(path + "/approve", digest=digest, confirm=True).json()["state"], "approved")
            self.assertEqual(submit.await_count, 4)  # Approval itself never calls SendGrid.
            self.assertEqual(post(path + "/dispatch", action="pause", confirm=False).status_code, 422)
            self.assertEqual(post(path + "/dispatch", action="pause", confirm=True).json()["state"], "paused")
            denied = client.post(base + path + "/dispatch", json={"action": "resume", "confirm": True},
                                 headers={**headers, "test-user": "other@example.com"})
            self.assertEqual(denied.status_code, 404)
            self.assertEqual(post(path + "/dispatch", action="resume", confirm=True).json()["state"], "approved")
            self.assertEqual(submit.await_count, 4)
