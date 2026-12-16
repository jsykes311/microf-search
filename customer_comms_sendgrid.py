"""SendGrid transport; never log error bodies, headers, or recipient data."""

import asyncio
import os
import stat
from pathlib import Path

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
    key, sender = sandbox_credentials()
    if not key or not sender:
        raise SystemExit("Sandbox not run: SENDGRID_API_KEY and CUSTOMER_COMMS_SENDER must be configured securely.")
    payload = sendgrid_payload(sender, {"subject": "Sandbox validation",
        "text": "Validation only", "html": "<p>Validation only</p>"},
        [{"email": "sandbox-check@example.com", "message_id": "sandbox-validation"}])
    status, _ = await submit(payload, key)
    print("SendGrid sandbox HTTP status:", status)
    if status != 200:
        raise SystemExit(1)


def sandbox_credentials():
    """Read sandbox-only credentials from a private file outside the checkout."""
    path = Path.home() / ".config" / "microf" / "sendgrid-sandbox.env"
    values = {}
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        pass
    else:
        with os.fdopen(fd, encoding="utf-8") as f:
            info = os.fstat(f.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                    or info.st_mode & 0o077 or info.st_size > 4096):
                raise SystemExit("Sandbox config must be a private regular file owned by you (chmod 600).")
            for line in f:
                name, sep, value = line.strip().partition("=")
                if sep and name in {"SENDGRID_API_KEY", "CUSTOMER_COMMS_SENDER"}:
                    values[name] = value.strip()
    return tuple(os.environ.get(name) or values.get(name, "")
                 for name in ("SENDGRID_API_KEY", "CUSTOMER_COMMS_SENDER"))


if __name__ == "__main__":
    asyncio.run(sandbox_check())
