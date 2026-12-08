from contextlib import closing
import json
import time
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
import pytest

import notice_sender as notices


@pytest.fixture(autouse=True)
def disk(monkeypatch, tmp_path):
    monkeypatch.delenv("RENDER", raising=False)
    monkeypatch.setenv("NOTICES_DB", str(tmp_path / "notices.sqlite3"))


TEMPLATE = {"version": "test", "subject": "Internal test", "body": "Hi {{first_name}}"}
KEY = "pre-repossession"
ACTOR = "reviewer@example.com"


def queue(rows):
    batch = str(uuid4())
    notices.stage_batch(batch, ACTOR, KEY, TEMPLATE, rows)
    return batch


def test_csv_uses_final_list_and_does_not_deduplicate():
    rows = notices.parse_recipients(
        b'email,first_name,status\r\ncase@example.com,"Casey, Jr.",hold\r\n'
        b'case@example.com,Casey,restricted\r\nbroken,Jamie,eligible\r\n'
    )
    assert rows == [
        ("case@example.com", "Casey, Jr.", "queued"),
        ("case@example.com", "Casey", "queued"),
        ("broken", "Jamie", "invalid address"),
    ]


def test_daily_cap_and_uncertain_send_recovery(monkeypatch):
    monkeypatch.setattr(notices, "DAILY_LIMIT", 2)
    queue([("test@example.com", "Casey", "queued")] * 3)
    start = time.time()
    first = notices.claim(start)
    assert notices.claim(start + 0.2) is None
    second = notices.claim(start + 2)
    assert first["id"] != second["id"]
    assert notices.claim(start + 700) is None
    with closing(notices.connection()) as db:
        assert db.execute("SELECT state FROM notice_rows WHERE id=?", (first["id"],)).fetchone()[0] == "unconfirmed"
    assert notices.claim(start + 86401)["id"] not in {first["id"], second["id"]}


def test_feedback_recovery_and_out_of_order_events():
    queue([("test@example.com", "Casey", "queued")])
    row = notices.claim(time.time())
    notices.finish(row["id"], "unconfirmed")
    mail = {"messageId": "example", "tags": {"moogle_notice": [row["id"]]}}
    notices.record_event({"eventType": "Bounce", "mail": mail, "bounce": {"bounceType": "Permanent"}})
    notices.record_event({"eventType": "Delivery", "mail": mail})
    notices.record_event({"eventType": "Send", "mail": mail})
    with closing(notices.connection()) as db:
        result = db.execute("SELECT state, first_name FROM notice_rows").fetchone()
        assert tuple(result) == ("hard bounce", "")


def test_private_report_and_retry_same_submission(monkeypatch, tmp_path):
    monkeypatch.setenv("NOTICES_ORIGIN", "https://moogle.example")
    config = tmp_path / "templates.json"
    config.write_text(json.dumps({KEY: TEMPLATE}))
    monkeypatch.setenv("NOTICES_TEMPLATES_PATH", str(config))
    monkeypatch.setattr(notices, "sending_enabled", lambda: True)
    monkeypatch.setattr(notices, "aws_clients", lambda: (None, None))
    monkeypatch.setattr(notices, "check_ses", lambda _: None)
    app = FastAPI()

    def authorize(request: Request):
        if request.cookies.get("test_session") != "approved":
            raise HTTPException(403)
        return ACTOR

    app.include_router(notices.router(authorize))
    with TestClient(app) as client:
        batch = str(uuid4())
        for path in ("/send-notices", "/api/notices", f"/api/notices/{batch}", f"/api/notices/{batch}/report.csv"):
            assert client.get(path).status_code == 403
        client.cookies.set("test_session", "approved")
        data = {"template_key": KEY, "batch_key": batch}
        files = {"file": ("list.csv", b"email\ncase@example.com\n")}
        assert client.post("/api/notices", data=data, files=files).status_code == 403
        for _ in range(2):
            assert client.post("/api/notices", data=data, files=files,
                               headers={"Origin": "https://moogle.example"}).status_code == 202
        assert client.get("/send-notices").status_code == 200
        report = client.get(f"/api/notices/{batch}")
        assert report.json()["counts"] == {"queued": 1}
        assert report.headers["cache-control"] == "private, no-store"
        assert "case@example.com" in client.get(f"/api/notices/{batch}/report.csv").text
        client.cookies.clear()
        assert client.get(f"/api/notices/{batch}/report.csv").status_code == 403


def test_moogle_session_only_and_explicit_allowlist(monkeypatch):
    import main
    from itsdangerous import URLSafeTimedSerializer

    monkeypatch.setattr(main, "_AZ_CLIENT_ID", "test-client")
    monkeypatch.setattr(main, "_AZ_TENANT_ID", "test-tenant")
    monkeypatch.setattr(main, "_SESSION_SECRET", "test-only-secret-not-for-production")
    monkeypatch.setattr(main, "_signer", URLSafeTimedSerializer(main._SESSION_SECRET))
    monkeypatch.setattr(main, "_SYNC_TOKEN", "test-sync")
    monkeypatch.setenv("NOTICES_ALLOWED_EMAILS", ACTOR)

    client = TestClient(main.app)
    path = "/api/notices"
    assert client.get(path).status_code == 401
    assert client.get(path, headers={"Authorization": "Bearer test-sync"}).status_code == 403
    client.cookies.set("session", main._signer.dumps("unrelated@example.com"))
    assert client.get(path).status_code == 403
    client.cookies.set("session", main._signer.dumps(ACTOR))
    assert client.get(path).status_code == 200
    assert client.get("/api/me").json()["can_send_notices"] is True
    monkeypatch.setattr(main, "_AZ_CLIENT_ID", "")
    assert client.get(path).status_code == 403


def test_ses_send_uses_private_configuration_and_opaque_tag(monkeypatch):
    from botocore.session import Session
    from botocore.stub import Stubber

    monkeypatch.setenv("NOTICES_FROM", "sender@example.com")
    monkeypatch.setenv("NOTICES_CONFIGURATION_SET", "notices")
    queue([("recipient@example.com", "Casey", "queued")])
    row = notices.claim(time.time())
    ses = Session().create_client("sesv2", region_name="us-east-1",
                                  aws_access_key_id="test", aws_secret_access_key="test")
    arguments = {
        "FromEmailAddress": "sender@example.com",
        "Destination": {"ToAddresses": ["recipient@example.com"]},
        "Content": {"Simple": {"Subject": {"Data": "Internal test"},
                               "Body": {"Text": {"Data": "Hi Casey"}}}},
        "ConfigurationSetName": "notices",
        "EmailTags": [{"Name": "moogle_notice", "Value": row["id"]}],
    }
    with Stubber(ses) as stub:
        stub.add_response("send_email", {"MessageId": "test-message"}, arguments)
        assert notices.send_row(ses, row)
        stub.assert_no_pending_responses()
    with closing(notices.connection()) as db:
        result = db.execute("SELECT state, first_name, ses_id FROM notice_rows").fetchone()
        assert tuple(result) == ("accepted", "", "test-message")
