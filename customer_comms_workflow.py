"""Authenticated workspace, audience review, and explicit send approval."""
import json
import os
import sqlite3
import uuid
from pathlib import Path

from fastapi import HTTPException, Request
from starlette.concurrency import run_in_threadpool

from customer_comms import approved_snapshot, email_valid, inspect_csv, review_csv, sendgrid_payload
from customer_comms_queue import Queue
from customer_comms_sendgrid import submit

PREFIX = "/api/customer-communications"
LIMITS = {"subject": 250, "text": 100000, "html": 200000}


def message(value):
    if not isinstance(value, dict) or set(value) != set(LIMITS):
        raise ValueError("Supply subject, plain text and HTML")
    if any(not isinstance(value[k], str) or len(value[k]) > n for k, n in LIMITS.items()):
        raise ValueError("Message exceeds its format or length limits")
    return value


def editor_design(value):
    if value is None:
        return None
    if (not isinstance(value, dict) or set(value) != {"blocks", "autoText"}
            or type(value["autoText"]) is not bool or not isinstance(value["blocks"], list)
            or len(value["blocks"]) > 40):
        raise ValueError("Invalid visual layout")
    for block in value["blocks"]:
        if (not isinstance(block, dict) or set(block) != {"kind", "text", "url"}
                or not isinstance(block["kind"], str)
                or block["kind"] not in {"heading", "text", "image", "button", "divider"}
                or not isinstance(block["text"], str) or len(block["text"]) > 3000
                or not isinstance(block["url"], str) or len(block["url"]) > 2048):
            raise ValueError("Invalid visual block")
    return value


async def read_json(request, limit):
    origin = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")
    if not origin or request.headers.get("origin") != origin:
        raise HTTPException(403, "Same-origin request required")
    if request.headers.get("content-type", "").split(";")[0].strip() != "application/json":
        raise HTTPException(415)
    raw = bytearray()
    async for chunk in request.stream():
        if len(raw) + len(chunk) > limit:
            raise HTTPException(413)
        raw.extend(chunk)
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        raise HTTPException(400, "Invalid request") from None
    if not isinstance(data, dict):
        raise HTTPException(400, "Invalid request")
    return data


def storage():
    root = Path(os.getenv("CUSTOMER_COMMS_DATA_DIR", ""))
    if (root == Path("/var/data/customer-comms") and not root.exists()
            and os.path.ismount(root.parent)):
        root.mkdir(mode=0o700, exist_ok=True)
    if (not root.is_absolute() or not root.is_dir() or root.is_symlink()
            or root.stat().st_mode & 0o077):
        raise HTTPException(503, "Private campaign storage unavailable")
    return Queue(root / "campaigns.sqlite")


def checked(call, *args):
    try:
        return call(*args)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from None
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    except sqlite3.IntegrityError:
        raise HTTPException(409, "This exact campaign was already staged") from None


def install_workflow(app, require_editor):
    @app.middleware("http")
    async def private_responses(request, call_next):
        response = await call_next(request)
        if request.url.path.startswith(PREFIX + "/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.get(PREFIX + "/workspace")
    def workspace(request: Request):
        owner = require_editor(request)
        revision, data = storage().workspace(owner)
        return {"revision": revision, **data}

    @app.post(PREFIX + "/workspace")
    async def save(request: Request):
        owner = require_editor(request)
        body = await read_json(request, 8_000_000)
        def save_draft():
            queue = storage()
            revision, data = queue.workspace(owner)
            if body.get("revision") != revision:
                raise ValueError("Workspace changed in another tab. Reload before saving.")
            data["draft"] = message(body.get("draft"))
            data["design"] = editor_design(body.get("design"))
            if "variants" in body or "decisions" in body:
                variants, decisions = body.get("variants"), body.get("decisions")
                if (not isinstance(variants, dict) or not isinstance(decisions, dict)
                        or len(variants) > 100 or len(decisions) > 50000
                        or any(not isinstance(v, list) or any(type(n) is not int for n in v)
                               for v in decisions.values())):
                    raise ValueError("Invalid draft variants or duplicate selections")
                data["variants"] = {k: message(v) for k, v in variants.items()}
                data["decisions"] = decisions
            return {"revision": queue.save_workspace(owner, revision, data)}
        return await run_in_threadpool(checked, save_draft)

    @app.post(PREFIX + "/audience/inspect")
    async def audience_inspect(request: Request):
        require_editor(request)
        body = await read_json(request, 25_000_000)
        raw, column = body.get("csv"), body.get("preference_column")
        if not isinstance(raw, str) or (column is not None and not isinstance(column, str)):
            raise HTTPException(422, "Choose a CSV and a valid preference column")
        try:
            encoded = raw.encode()
        except UnicodeError:
            raise HTTPException(422, "Invalid CSV encoding") from None
        return await run_in_threadpool(checked, inspect_csv, encoded, column)

    @app.post(PREFIX + "/audience")
    async def audience(request: Request):
        owner = require_editor(request)
        body = await read_json(request, 25_000_000)
        def review():
            queue = storage()
            revision, data = queue.workspace(owner)
            if body.get("revision") != revision:
                raise ValueError("Workspace changed in another tab. Reload before importing.")
            raw, mapping = body.get("csv"), body.get("mapping")
            flags = [body.get(name) for name in ("opted_in", "opted_out")]
            if (not isinstance(raw, str) or not isinstance(mapping, dict)
                    or not all(isinstance(value, str) for value in mapping.values())
                    or not all(isinstance(group, list) and len(group) <= 25 and
                               all(isinstance(item, str) and len(item) <= 128 for item in group)
                               for group in flags)):
                raise ValueError("Invalid CSV mapping or preference flags")
            try:
                encoded = raw.encode()
            except UnicodeError:
                raise ValueError("Invalid CSV encoding") from None
            rows, summary = review_csv(encoded, mapping, opted_in=flags[0], opted_out=flags[1])
            data.update(rows=rows, summary=summary)
            data.pop("variants", None)
            data.pop("decisions", None)
            return {"revision": queue.save_workspace(owner, revision, data), "rows": rows, "summary": summary}
        return await run_in_threadpool(checked, review)

    @app.post(PREFIX + "/stage")
    async def stage(request: Request):
        owner = require_editor(request)
        body = await read_json(request, 8_000_000)
        def stage_review():
            queue = storage()
            revision, data = queue.workspace(owner)
            variants, decisions = body.get("variants"), body.get("decisions")
            sender = os.getenv("CUSTOMER_COMMS_SENDER", "")
            if (body.get("revision") != revision or not data.get("rows")
                    or not isinstance(variants, dict) or not isinstance(decisions, dict)):
                raise ValueError("Load the current audience and supply variant and duplicate decisions")
            if body.get("no_attachments_required") is not True:
                raise ValueError("Confirm that none of the included privacy types requires an attachment")
            snapshot, digest = approved_snapshot(data["rows"], decisions,
                                                 {k: message(v) for k, v in variants.items()}, sender)
            return {"campaign": queue.stage(snapshot, digest, owner)}
        return await run_in_threadpool(checked, stage_review)

    @app.get(PREFIX + "/review/{campaign}")
    def campaign_review(campaign: str, request: Request):
        owner = require_editor(request)
        return checked(storage().campaign_review, campaign, owner)

    @app.post(PREFIX + "/review/{campaign}/test")
    async def internal_test(campaign: str, request: Request):
        owner = require_editor(request)
        body = await read_json(request, 4096)
        key = os.getenv("SENDGRID_API_KEY", "")
        allowed = {e.strip().casefold() for e in os.getenv("CUSTOMER_COMMS_TEST_ALLOWLIST", "").split(",")}
        recipient, variant = body.get("recipient"), body.get("variant")
        if (os.getenv("CUSTOMER_COMMS_REVIEW_ONLY") == "1"
                or os.getenv("CUSTOMER_COMMS_INTERNAL_TEST_ENABLED") != "1" or not key
                or not isinstance(recipient, str) or not email_valid(recipient)
                or not recipient.casefold().endswith("@microf.com") or recipient.casefold() not in allowed):
            raise HTTPException(403, "Internal test not enabled for this mailbox")
        if body.get("confirm") is not True or not isinstance(variant, str):
            raise HTTPException(422, "Explicit confirmation and a variant are required")
        queue = await run_in_threadpool(storage)
        sender, content = await run_in_threadpool(checked, queue.reserve_test, campaign, owner, variant)
        payload = sendgrid_payload(sender, content, [{"email": recipient, "message_id": uuid.uuid4().hex}],
                                   sandbox=False)
        status, _ = await submit(payload, key, live_enabled=True)
        state = await run_in_threadpool(queue.finish_test, campaign, variant, status)
        return {"state": state}

    @app.post(PREFIX + "/review/{campaign}/approve")
    async def approve(campaign: str, request: Request):
        owner = require_editor(request)
        if os.getenv("CUSTOMER_COMMS_REVIEW_ONLY") == "1":
            raise HTTPException(403, "Campaign approval is disabled in review mode")
        body = await read_json(request, 4096)
        await run_in_threadpool(lambda: checked(storage().approve_reviewed, campaign,
                                                body.get("digest"), owner, body.get("confirm")))
        return {"state": "approved"}

    @app.post(PREFIX + "/review/{campaign}/dispatch")
    async def dispatch_control(campaign: str, request: Request):
        owner = require_editor(request)
        body = await read_json(request, 4096)
        action = body.get("action")
        if action not in ("pause", "resume") or body.get("confirm") is not True:
            raise HTTPException(422, "Explicit pause or resume confirmation required")
        def apply():
            queue = storage()
            checked(lambda: queue.pause(campaign, owner, resume=action == "resume", owned=True))
        await run_in_threadpool(apply)
        return {"state": "approved" if action == "resume" else "paused"}

    @app.post(PREFIX + "/review/{campaign}/reconcile")
    async def reconcile(campaign: str, request: Request):
        owner = require_editor(request)
        body = await read_json(request, 4096)
        decision, reference = body.get("decision"), body.get("reference", "")
        if (decision not in ("signed_events", "close_unknown") or body.get("confirm") is not True
                or not isinstance(reference, str)):
            raise HTTPException(422, "Explicit reconciliation decision required")
        if decision == "close_unknown":
            reviewers = {email.strip().casefold() for email in
                         os.getenv("CUSTOMER_COMMS_RECONCILIATION_ALLOWLIST", "").split(",")}
            if owner not in reviewers:
                raise HTTPException(403, "Closing unverified sends requires reconciliation permission")
        return await run_in_threadpool(lambda: checked(lambda: storage().reconcile_uncertain(
            campaign, owner, close_unverified=decision == "close_unknown", reference=reference)))
