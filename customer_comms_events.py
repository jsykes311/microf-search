"""Verify SendGrid's signature before parsing or retaining any event data."""
import base64
import json
import re
import time

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

MAX_BODY = 2 * 1024 * 1024
KINDS = {"processed", "deferred", "delivered", "bounce", "dropped"}


def verified_events(body, signature, timestamp, public_key, *, now=None):
    if (len(body) > MAX_BODY or not re.fullmatch(r"[0-9]{1,12}", timestamp)
            or len(signature) > 256 or len(public_key) > 2048):
        raise ValueError("Invalid webhook envelope")
    now = int(time.time()) if now is None else now
    # Bound future skew; deduplication protects delayed provider retries.
    if not now - 86400 <= int(timestamp) <= now + 300:
        raise ValueError("Invalid webhook timestamp")
    try:
        key = serialization.load_der_public_key(base64.b64decode(public_key, validate=True))
        if not isinstance(key, ec.EllipticCurvePublicKey):
            raise ValueError()
        key.verify(base64.b64decode(signature, validate=True), timestamp.encode() + body,
                   ec.ECDSA(hashes.SHA256()))
    except (ValueError, InvalidSignature) as exc:
        raise ValueError("Invalid webhook signature") from exc
    batch = json.loads(body)
    if not isinstance(batch, list) or len(batch) > 10000:
        raise ValueError("Invalid webhook batch")
    retained = []
    for event in batch:
        if not isinstance(event, dict):
            continue
        kind, eid, mid, ts = (event.get(k) for k in
                              ("event", "sg_event_id", "moogle_message_id", "timestamp"))
        if (isinstance(kind, str) and kind in KINDS and isinstance(eid, str)
                and 0 < len(eid) <= 512 and isinstance(mid, str)
                and re.fullmatch(r"[a-f0-9]{32}", mid)
                and type(ts) is int and 0 < ts <= now + 300):
            retained.append((eid, kind, ts, mid))
    return retained
