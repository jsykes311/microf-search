"""Restricted consumer notice intake, durable queue, and private SES reports."""
import asyncio
from collections import Counter
from contextlib import closing
import csv
from email.utils import parseaddr
import io
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import time
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, Response

log = logging.getLogger(__name__)
DAILY_LIMIT = 5000
MAX_BYTES = 2 * 1024 * 1024
TEMPLATE_KEYS = {"pre-repossession", "bankruptcy-servicing"}
PRIVATE = {"Cache-Control": "private, no-store", "Referrer-Policy": "no-referrer"}
EMAIL = re.compile(r"[^\s@<>(),;:\\\"\[\]]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,63}")


def allowed(email):
    addresses = os.getenv("NOTICES_ALLOWED_EMAILS", "").lower().split(",")
    return bool(email and email.lower() in {address.strip() for address in addresses})


def templates():
    path = os.getenv("NOTICES_TEMPLATES_PATH")
    if not path:
        return {}
    with open(path, encoding="utf-8") as stream:
        entries = json.load(stream)
    for key, item in entries.items():
        if (key not in TEMPLATE_KEYS or not item["version"].strip() or
                not item["subject"].strip() or not item["body"].strip() or
                any(char in item["subject"] for char in "\r\n{}")):
            raise ValueError("Invalid approved notices template")
    return entries


def connection():
    if os.getenv("RENDER") and not Path("/var/data").is_mount():
        raise RuntimeError("Notices require the Render persistent disk")
    path = Path(os.getenv("NOTICES_DB", "/var/data/notices/batches.sqlite3"))
    if os.getenv("RENDER") and not path.resolve().is_relative_to("/var/data"):
        raise RuntimeError("Notices database must be on the Render persistent disk")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    path.touch(mode=0o600, exist_ok=True)
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA secure_delete=ON")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS notice_batches (
            id TEXT PRIMARY KEY, actor TEXT NOT NULL, created REAL NOT NULL,
            template TEXT NOT NULL, version TEXT NOT NULL, subject TEXT NOT NULL, body TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS notice_rows (
            id TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES notice_batches(id),
            position INTEGER NOT NULL, email TEXT NOT NULL, first_name TEXT NOT NULL,
            state TEXT NOT NULL, attempted REAL, ses_id TEXT
        );
        CREATE INDEX IF NOT EXISTS notice_rows_queue ON notice_rows(state, batch, position);
        CREATE INDEX IF NOT EXISTS notice_rows_attempted ON notice_rows(attempted);
    """)
    return db


def parse_recipients(data):
    try:
        reader = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
        header = [value.strip().lower() for value in next(reader, [])]
        if header.count("email") != 1 or len(header) != len(set(header)):
            raise ValueError("Include one email column. The first_name column is optional.")
        email_at = header.index("email")
        name_at = header.index("first_name") if "first_name" in header else None
        rows = []
        for record in reader:
            if not any(record):
                continue
            if len(record) != len(header):
                raise ValueError(f"Unexpected column count on CSV line {reader.line_num}.")
            email = record[email_at].strip()
            name = record[name_at].strip() if name_at is not None else ""
            if len(email) > 254 or len(name) > 100 or any(ord(char) < 32 for char in email + name):
                raise ValueError(f"Invalid field on CSV line {reader.line_num}.")
            valid = bool(EMAIL.fullmatch(email) and parseaddr(email)[1] == email)
            rows.append((email, name, "queued" if valid else "invalid address"))
            if len(rows) > DAILY_LIMIT:
                raise ValueError(f"Upload up to {DAILY_LIMIT:,} rows per batch.")
        if not rows:
            raise ValueError("The CSV has no recipients.")
        return rows
    except (UnicodeError, csv.Error):
        raise ValueError("Upload a valid UTF-8 CSV.") from None


def stage_batch(batch, actor, key, template, rows):
    with closing(connection()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        existing = db.execute("SELECT actor FROM notice_batches WHERE id=?", (batch,)).fetchone()
        if existing:
            if existing["actor"] != actor:
                raise HTTPException(409, "Batch identifier already in use.")
            return
        db.execute("INSERT INTO notice_batches VALUES (?, ?, ?, ?, ?, ?, ?)",
                   (batch, actor, time.time(), key, template["version"], template["subject"], template["body"]))
        db.executemany("""INSERT INTO notice_rows (id, batch, position, email, first_name, state)
                          VALUES (?, ?, ?, ?, ?, ?)""",
                       ((uuid4().hex, batch, index, email, name if state == "queued" else "", state)
                        for index, (email, name, state) in enumerate(rows, 1)))


def claim(now):
    with closing(connection()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""UPDATE notice_rows SET state='unconfirmed', first_name=''
                      WHERE state='sending' AND attempted < ?""", (now - 600,))
        count, latest = db.execute("SELECT COUNT(*), MAX(attempted) FROM notice_rows WHERE attempted > ?",
                                   (now - 86400,)).fetchone()
        if count >= DAILY_LIMIT or (latest is not None and now - latest < 1):
            return None
        row = db.execute("""SELECT r.*, b.subject, b.body FROM notice_rows r
                            JOIN notice_batches b ON r.batch=b.id WHERE r.state='queued'
                            ORDER BY b.created, r.position LIMIT 1""").fetchone()
        if row:
            db.execute("UPDATE notice_rows SET state='sending', attempted=? WHERE id=?", (now, row["id"]))
        return row


def finish(row_id, state, ses_id=None):
    with closing(connection()) as db, db:
        db.execute("""UPDATE notice_rows SET state=?, ses_id=COALESCE(?, ses_id),
                      first_name=CASE WHEN ?='queued' THEN first_name ELSE '' END,
                      attempted=CASE WHEN ?='queued' THEN NULL ELSE attempted END
                      WHERE id=? AND state='sending'""", (state, ses_id, state, state, row_id))


def record_event(event):
    kind = event.get("eventType")
    bounce = event.get("bounce", {}).get("bounceType")
    states = {"Send": "accepted", "Delivery": "delivered", "Reject": "rejected",
              "Rendering Failure": "rejected", "Complaint": "complaint", "DeliveryDelay": "delayed"}
    state = states.get(kind)
    if kind == "Bounce":
        state = {"Permanent": "hard bounce", "Transient": "soft bounce"}.get(bounce, "bounce")
    if not state:
        return
    mail = event["mail"]
    row_id, = mail.get("tags", {}).get("moogle_notice", [])
    if not re.fullmatch("[0-9a-f]{32}", row_id):
        return
    with closing(connection()) as db, db:
        db.execute("""UPDATE notice_rows SET state=?, first_name='', ses_id=COALESCE(ses_id, ?)
                      WHERE id=? AND state NOT IN ('queued', 'invalid address', 'complaint')
                      AND (ses_id IS NULL OR ses_id=?)
                      AND (state NOT IN ('hard bounce','soft bounce','bounce','rejected') OR ?='complaint')
                      AND (state!='delivered' OR ? NOT IN ('accepted','delayed'))
                      AND (state!='delayed' OR ?!='accepted')""",
                   (state, mail["messageId"], row_id, mail["messageId"], state, state, state))


def collect_events(sqs, url):
    messages = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", [])
    for message in messages:
        try:
            envelope = json.loads(message["Body"])
            if envelope.get("TopicArn") != os.environ["NOTICES_TOPIC_ARN"]:
                raise ValueError("Unexpected event source")
            event = json.loads(envelope["Message"])
            if event.get("mail", {}).get("tags", {}).get("moogle_notice"):
                record_event(event)
        except (KeyError, TypeError, ValueError):
            log.warning("Discarded malformed SES event in the private notice queue")
        sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])


def send_row(ses, row):
    from botocore.exceptions import ClientError

    try:
        result = ses.send_email(
            FromEmailAddress=os.environ["NOTICES_FROM"],
            Destination={"ToAddresses": [row["email"]]},
            Content={"Simple": {"Subject": {"Data": row["subject"]},
                                "Body": {"Text": {"Data": row["body"].replace("{{first_name}}", row["first_name"] or "there")}}}},
            ConfigurationSetName=os.environ["NOTICES_CONFIGURATION_SET"],
            EmailTags=[{"Name": "moogle_notice", "Value": row["id"]}],
        )
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code in {"TooManyRequestsException", "Throttling", "ThrottlingException"}:
            finish(row["id"], "queued")
            return False
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 500)
        finish(row["id"], "rejected" if 400 <= status < 500 else "unconfirmed")
    except Exception:
        # SES has no idempotency key. An ambiguous send must not automatically retry.
        finish(row["id"], "unconfirmed")
    else:
        finish(row["id"], "accepted", result["MessageId"])
    return True


def retention_days():
    try:
        return max(0, int(os.getenv("NOTICES_REPORT_EMAIL_DAYS", "0")))
    except ValueError:
        return 0


def purge_report_addresses():
    with closing(connection()) as db, db:
        db.execute("""UPDATE notice_rows SET email=''
                      WHERE email!='' AND state NOT IN ('queued','sending')
                      AND COALESCE(attempted, (SELECT created FROM notice_batches
                                                WHERE id=notice_rows.batch)) < ?""",
                   (time.time() - retention_days() * 86400,))


def configured():
    return retention_days() > 0 and all(os.getenv(name) for name in ("NOTICES_FROM", "NOTICES_CONFIGURATION_SET",
               "NOTICES_SQS_URL", "NOTICES_TOPIC_ARN", "NOTICES_SES_IDENTITY", "AWS_REGION",
               "NOTICES_ALLOWED_EMAILS", "NOTICES_ORIGIN"))


def sending_enabled():
    return configured() and os.getenv("NOTICES_SEND_ENABLED") == "1"


def check_ses(ses):
    account = ses.get_account()
    identity = ses.get_email_identity(EmailIdentity=os.environ["NOTICES_SES_IDENTITY"])
    destinations = ses.get_configuration_set_event_destinations(
        ConfigurationSetName=os.environ["NOTICES_CONFIGURATION_SET"]
    )["EventDestinations"]
    enabled = [destination for destination in destinations if destination.get("Enabled")]
    expected = {"DELIVERY", "BOUNCE", "COMPLAINT", "REJECT", "DELIVERY_DELAY", "SEND"}
    quota = account.get("SendQuota", {})
    sender = os.environ["NOTICES_FROM"].lower()
    if not (
        account.get("ProductionAccessEnabled")
        and account.get("SendingEnabled")
        and quota.get("Max24HourSend", 0) >= DAILY_LIMIT
        and quota.get("MaxSendRate", 0) >= 1
        and account.get("VdmAttributes", {}).get("VdmEnabled", "DISABLED") == "DISABLED"
        and identity.get("VerifiedForSendingStatus")
        and identity.get("FeedbackForwardingStatus") is False
        and sender == os.environ["NOTICES_SES_IDENTITY"].lower()
        and identity.get("IdentityType") == "EMAIL_ADDRESS"
        and len(enabled) == 1
        and enabled[0].get("SnsDestination", {}).get("TopicArn") == os.environ["NOTICES_TOPIC_ARN"]
        and expected.issubset(enabled[0].get("MatchingEventTypes", []))
        and not {"OPEN", "CLICK"}.intersection(enabled[0].get("MatchingEventTypes", []))
    ):
        raise RuntimeError("SES notice configuration has not passed preflight")


def aws_clients():
    import boto3
    from botocore.config import Config

    config = Config(region_name=os.environ["AWS_REGION"], connect_timeout=4, read_timeout=8,
                    retries={"total_max_attempts": 1})
    return boto3.client("sesv2", config=config), boto3.client("sqs", config=config)


async def worker():
    if not configured():
        return
    ses, sqs = aws_clients()
    next_purge = 0
    next_events = 0
    next_preflight = 0
    while True:
        delay = 1.05
        try:
            now = time.time()
            if now >= next_purge:
                await asyncio.to_thread(purge_report_addresses)
                next_purge = now + 3600
            if now >= next_events:
                await asyncio.to_thread(collect_events, sqs, os.environ["NOTICES_SQS_URL"])
                next_events = now + 5
            if sending_enabled():
                if now >= next_preflight:
                    await asyncio.to_thread(check_ses, ses)
                    next_preflight = now + 60
                row = await asyncio.to_thread(claim, now)
                if row and not await asyncio.to_thread(send_row, ses, row):
                    delay = 30
        except Exception as exc:
            log.warning("Notice worker will retry after %s", type(exc).__name__)
            delay = 15
        await asyncio.sleep(delay)


def router(authorize):
    routes = APIRouter(dependencies=[Depends(authorize)])

    def verify_before_queueing():
        ses, _ = aws_clients()
        check_ses(ses)

    @routes.get("/send-notices")
    def page():
        return FileResponse(Path(__file__).parent / "notice_templates" / "send-notices.html", headers=PRIVATE)

    @routes.get("/api/notices")
    def batches():
        with closing(connection()) as db:
            records = db.execute("""SELECT b.id, b.actor, b.created, b.template, b.version,
                                    COUNT(r.id) AS recipients FROM notice_batches b
                                    JOIN notice_rows r ON r.batch=b.id GROUP BY b.id
                                    ORDER BY b.created DESC LIMIT 100""").fetchall()
        options = [{"key": key, "version": value["version"], "subject": value["subject"], "body": value["body"]}
                   for key, value in templates().items()]
        return JSONResponse({"sending": sending_enabled(), "templates": options,
                             "batches": [dict(record) for record in records]}, headers=PRIVATE)

    @routes.post("/api/notices")
    async def upload(request: Request, template_key: str = Form(), batch_key: UUID = Form(),
                     file: UploadFile = File(), actor=Depends(authorize)):
        origin = os.getenv("NOTICES_ORIGIN", "").rstrip("/")
        if not origin or request.headers.get("origin") != origin:
            raise HTTPException(403, "Invalid request origin.")
        if not sending_enabled():
            raise HTTPException(503, "Live sending is disabled.")
        template = templates().get(template_key)
        if not template:
            raise HTTPException(422, "Choose a configured notice template.")
        data = await file.read(MAX_BYTES + 1)
        await file.close()
        if len(data) > MAX_BYTES:
            raise HTTPException(413, "CSV uploads are limited to 2 MB.")
        try:
            rows = parse_recipients(data)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        try:
            await asyncio.to_thread(verify_before_queueing)
        except Exception as exc:
            log.warning("Notice SES preflight failed: %s", type(exc).__name__)
            raise HTTPException(503, "SES is not ready. No new batch was queued.") from None
        await asyncio.to_thread(stage_batch, str(batch_key), actor, template_key, template, rows)
        return JSONResponse({"id": str(batch_key)}, status_code=202, headers=PRIVATE)

    def report_rows(batch):
        with closing(connection()) as db:
            rows = [dict(row) for row in db.execute(
                "SELECT position, email, state FROM notice_rows WHERE batch=? ORDER BY position", (str(batch),))]
        if not rows:
            raise HTTPException(404, "Batch not found.")
        return rows

    @routes.get("/api/notices/{batch}")
    def report(batch: UUID):
        rows = report_rows(batch)
        return JSONResponse({"counts": dict(Counter(row["state"] for row in rows)), "rows": rows}, headers=PRIVATE)

    @routes.get("/api/notices/{batch}/report.csv")
    def export(batch: UUID):
        buffer = io.StringIO(newline="")
        writer = csv.writer(buffer)
        writer.writerow(["row", "email", "outcome"])
        for row in report_rows(batch):
            email = row["email"]
            if email and email[0] in "=+-@":
                email = "'" + email
            writer.writerow([row["position"], email, row["state"]])
        return Response(buffer.getvalue(), media_type="text/csv",
                        headers={**PRIVATE, "Content-Disposition": 'attachment; filename="notice-delivery.csv"'})

    return routes
