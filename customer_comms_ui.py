"""Fail-closed editor and signed provider callback; neither endpoint sends mail."""
import asyncio
import csv
import io
import logging
import os
import re
import secrets
from contextlib import suppress
from pathlib import Path

from fastapi import HTTPException, Request
from fastapi.responses import Response
from starlette.concurrency import run_in_threadpool

from customer_comms import authorized
from customer_comms_events import MAX_BODY, verified_events
from customer_comms_queue import Queue
from customer_comms_workflow import install_workflow, storage
from customer_comms_worker import run_worker

WEBHOOK = "/webhook/customer-comms/sendgrid"


def install_customer_comms(app, session_email, identity_ready):
    def active():
        service = os.getenv("RENDER_SERVICE_ID")
        target = os.getenv("CUSTOMER_COMMS_SERVICE_ID")
        return bool(identity_ready and os.getenv("CUSTOMER_COMMS_ENABLED") == "1"
                    and service and service == target and os.getenv("CUSTOMER_COMMS_ALLOWLIST", "").strip())

    def require_editor(request):
        if not active():
            raise HTTPException(404)
        email = session_email(request)
        if not authorized(email, enabled=True,
                          service=os.getenv("RENDER_SERVICE_ID"),
                          target=os.getenv("CUSTOMER_COMMS_SERVICE_ID"),
                          identity_ready=identity_ready,
                          allowlist=os.getenv("CUSTOMER_COMMS_ALLOWLIST", "")):
            raise HTTPException(403)
        return email.casefold()

    install_workflow(app, require_editor)

    async def dispatch_worker():
        try:
            queue = await run_in_threadpool(storage)
            await run_worker(queue, os.getenv("SENDGRID_API_KEY", ""), live_enabled=True)
        except Exception as exc:
            # Never log provider payloads, recipient data, or exception details.
            logging.getLogger(__name__).error("Customer Communications worker stopped (%s)",
                                              type(exc).__name__)

    @app.on_event("startup")
    async def start_dispatch_worker():
        if (active() and os.getenv("CUSTOMER_COMMS_REVIEW_ONLY") != "1"
                and os.getenv("CUSTOMER_COMMS_LIVE_WORKER_ENABLED") == "1"
                and os.getenv("SENDGRID_API_KEY") and os.getenv("CUSTOMER_COMMS_WEBHOOK_PUBLIC_KEY")):
            app.state.customer_comms_worker = asyncio.create_task(dispatch_worker())

    @app.on_event("shutdown")
    async def stop_dispatch_worker():
        task = getattr(app.state, "customer_comms_worker", None)
        if task:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    @app.get("/customer-communications", include_in_schema=False)
    async def editor(request: Request):
        require_editor(request)
        nonce = secrets.token_urlsafe(24)
        page = Path(__file__).with_name("customer_comms_editor.html").read_text(encoding="utf-8")
        return Response(page.replace("{{NONCE}}", nonce), media_type="text/html", headers={
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "Content-Security-Policy": f"default-src 'none'; script-src 'nonce-{nonce}'; "
            "style-src 'unsafe-inline'; connect-src 'self'; frame-src 'self' about:; frame-ancestors 'none'; base-uri 'none'",
        })

    @app.post(WEBHOOK, include_in_schema=False)
    async def delivery(request: Request):
        key = os.getenv("CUSTOMER_COMMS_WEBHOOK_PUBLIC_KEY")
        directory = os.getenv("CUSTOMER_COMMS_DATA_DIR")
        if not active() or os.getenv("CUSTOMER_COMMS_REVIEW_ONLY") == "1" or not key or not directory:
            raise HTTPException(404)
        root = Path(directory)
        if not root.is_absolute() or not root.is_dir() or root.stat().st_mode & 0o077:
            raise HTTPException(503, "Delivery storage unavailable")
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_BODY:
                raise HTTPException(413)
            body.extend(chunk)
        try:
            events = verified_events(bytes(body),
                request.headers.get("X-Twilio-Email-Event-Webhook-Signature", ""),
                request.headers.get("X-Twilio-Email-Event-Webhook-Timestamp", ""), key)
        except (ValueError, RecursionError):
            raise HTTPException(400, "Invalid webhook") from None
        if events:
            await run_in_threadpool(lambda: Queue(root / "campaigns.sqlite").record_delivery(events))
        return Response(status_code=204)

    @app.get("/api/customer-communications/{campaign}/delivery.csv", include_in_schema=False)
    async def report(campaign: str, request: Request):
        require_editor(request)
        directory = os.getenv("CUSTOMER_COMMS_DATA_DIR", "")
        root = Path(directory)
        db = root / "campaigns.sqlite"
        if (not re.fullmatch(r"[a-f0-9]{32}", campaign) or not root.is_absolute()
                or not root.is_dir() or root.stat().st_mode & 0o077 or not db.is_file()):
            raise HTTPException(404)
        rows = await run_in_threadpool(lambda: Queue(db).delivery_report(campaign))
        if not rows:
            raise HTTPException(404)
        out = io.StringIO()
        writer = csv.DictWriter(out, fieldnames=["row_no", "submission", "delivery", "message_id"])
        writer.writeheader()
        writer.writerows(rows)
        return Response(out.getvalue(), media_type="text/csv", headers={
            "Cache-Control": "no-store",
            "Content-Disposition": 'attachment; filename="moogle-delivery.csv"',
        })
