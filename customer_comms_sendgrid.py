"""SendGrid transport; never log error bodies, headers, or recipient data."""

import asyncio
import os

import httpx

from customer_comms import sendgrid_payload

ENDPOINT = "https://api.sendgrid.com/v3/mail/send"


async def submit(payload, key, *, live_enabled=False, transport=None):
    sandbox = payload.get("mail_settings", {}).get("sandbox_mode", {}).get("enable")
    if not key or not (sandbox is True or (sandbox is False and live_enabled is True)):
        raise ValueError("SendGrid transport is not enabled for this request")
    if set(payload.get("mail_settings", {})) != {"sandbox_mode"}:
        raise ValueError("Unsupported mail settings")
    try:
        async with httpx.AsyncClient(timeout=20, follow_redirects=False,
                                     transport=transport) as client:
            response = await client.post(ENDPOINT, json=payload,
                                         headers={"Authorization": "Bearer " + key})
    except httpx.RequestError:
        return None, 0
    raw = response.headers.get("Retry-After", "")
    delay = int(raw) if raw.isascii() and raw.isdigit() and len(raw) < 7 else 0
    return response.status_code, delay


async def sandbox_check():
    key = os.environ.get("SENDGRID_API_KEY", "")
    sender = os.environ.get("CUSTOMER_COMMS_SENDER", "")
    if not key or not sender:
        raise SystemExit("Sandbox not run: SENDGRID_API_KEY and CUSTOMER_COMMS_SENDER must be configured securely.")
    payload = sendgrid_payload(sender, {"subject": "Sandbox validation",
        "text": "Validation only", "html": "<p>Validation only</p>"},
        [{"email": "sandbox-check@example.com", "message_id": "sandbox-validation"}])
    status, _ = await submit(payload, key)
    print("SendGrid sandbox HTTP status:", status)
    if status != 200:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(sandbox_check())
