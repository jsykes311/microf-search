"""Customer communications audience review and SendGrid request primitives.

No network requests or storage are opened by importing this module.
"""

import csv
import hashlib
import io
import json
import re
from collections import Counter, defaultdict

MAX_CSV_BYTES = 12 * 1024 * 1024
MAX_ROWS = 50000
ADDRESS = re.compile(r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")


def authorized(email, *, enabled, service, target, identity_ready, allowlist):
    """Use a real session identity; never accept the app's dev-mode identity."""
    members = {entry.strip().casefold() for entry in allowlist.split(",") if entry.strip()}
    return bool(enabled is True and identity_ready is True and service and target
                and service == target and email and email_valid(email)
                and email.casefold() in members)


def email_valid(value):
    if len(value) > 254 or not ADDRESS.fullmatch(value):
        return False
    local, domain = value.rsplit("@", 1)
    return (len(local) <= 64 and not local.startswith(".") and not local.endswith(".")
            and ".." not in local
            and all(0 < len(label) <= 63 and not label.startswith("-")
                    and not label.endswith("-") for label in domain.split(".")))


def review_csv(raw, mapping, *, opted_in, opted_out):
    """Preserve every mapped customer row, including invalid and duplicate rows."""
    if len(raw) > MAX_CSV_BYTES:
        raise ValueError("CSV exceeds size limit")
    needed = {"email", "account", "opt_out", "privacy_type"}
    if set(mapping) != needed or len(set(mapping.values())) != len(needed):
        raise ValueError("Map four distinct required columns")
    yes = {x.strip().casefold() for x in opted_out}
    no = {x.strip().casefold() for x in opted_in}
    if yes & no or "" in yes | no:
        raise ValueError("A preference value cannot be assigned twice or be blank")
    try:
        table = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
        names = table.fieldnames or []
        if len(names) != len(set(names)) or not set(mapping.values()) <= set(names):
            raise ValueError("Missing or duplicate CSV headers")
        rows = []
        groups = defaultdict(list)
        for n, source in enumerate(table, 1):
            if n > MAX_ROWS or None in source or any(v is None for v in source.values()):
                raise ValueError("Too many CSV rows or inconsistent row width")
            row = {key: source[column].strip() for key, column in mapping.items()}
            if any(len(v) > 1024 for v in row.values()):
                raise ValueError("Mapped value exceeds size limit")
            flag = row["opt_out"].casefold()
            row.update(row=n, valid=email_valid(row["email"]),
                       preference="out" if flag in yes else "in" if flag in no else "unknown")
            rows.append(row)
            if row["email"]:
                groups[row["email"].casefold()].append(row)
    except (UnicodeError, csv.Error) as exc:
        raise ValueError("Invalid UTF-8 CSV") from exc
    for row in rows:
        bucket = groups.get(row["email"].casefold(), [])
        row["duplicate"] = len(bucket) > 1
        row["conflict"] = len({(r["preference"], r["privacy_type"]) for r in bucket}) > 1
    return rows, {
        "rows": len(rows), "valid": sum(r["valid"] for r in rows),
        "invalid": sum(not r["valid"] for r in rows),
        "duplicate_addresses": sum(len(g) > 1 for g in groups.values()),
        "duplicate_rows": sum(r["duplicate"] for r in rows),
        "conflicted_addresses": len({r["email"].casefold() for r in rows if r["conflict"]}),
        "preferences": dict(Counter(r["preference"] for r in rows)),
        "privacy_types": dict(Counter(r["privacy_type"] for r in rows)),
    }


def inspect_csv(raw, preference_column=None):
    """Return schema and preference counts, never the rows or email samples."""
    if len(raw) > MAX_CSV_BYTES:
        raise ValueError("CSV exceeds size limit")
    try:
        table = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
        headers = table.fieldnames or []
        if (not 4 <= len(headers) <= 500 or len(headers) != len(set(headers))
                or any(not h.strip() or len(h) > 250 for h in headers)):
            raise ValueError("Use a CSV with at least four distinct, nonblank column names")
        result = {"headers": headers}
        if preference_column is None:
            return result
        if preference_column not in headers:
            raise ValueError("Choose a preference column from this file")
        flags, blanks, other = Counter(), 0, 0
        for n, row in enumerate(table, 1):
            if n > MAX_ROWS or None in row or any(v is None for v in row.values()):
                raise ValueError("Too many CSV rows or inconsistent row width")
            flag = row[preference_column].strip().casefold()
            if not flag:
                blanks += 1
            elif len(flag) > 128 or (flag not in flags and len(flags) == 50):
                other += 1
            else:
                flags[flag] += 1
        result.update(flags=[{"value": key, "count": count} for key, count in flags.most_common()],
                      blanks=blanks, other=other)
        return result
    except (UnicodeError, csv.Error):
        raise ValueError("Invalid UTF-8 CSV") from None


def approved_snapshot(rows, decisions, variants, sender):
    """Freeze an explicit decision per duplicate group; never override opt-outs."""
    if not email_valid(sender):
        raise ValueError("Invalid sender")
    groups = defaultdict(list)
    for row in rows:
        if row["email"]:
            groups[row["email"].casefold()].append(row)
    required = {email for email, group in groups.items() if len(group) > 1}
    if set(decisions) != required:
        raise ValueError("Resolve every duplicate address")
    selected = []
    for email, group in groups.items():
        eligible = {r["row"] for r in group if r["valid"] and r["account"] and
                    r["privacy_type"] and r["preference"] == "in"}
        choice = decisions.get(email, sorted(eligible))
        if (not isinstance(choice, list) or any(type(i) is not int for i in choice)
                or len(choice) != len(set(choice)) or not set(choice) <= eligible):
            raise ValueError("Duplicate decision selected an ineligible row")
        if len(group) > 1 and any(r["preference"] != "in" for r in group) and choice:
            raise ValueError("Conflicting or opted-out address must be held")
        selected.extend(r for r in group if r["row"] in choice)
    if not selected:
        raise ValueError("No eligible recipients")
    kinds = {r["privacy_type"] for r in selected}
    if not kinds <= set(variants):
        raise ValueError("Configure content for every included privacy type")
    frozen = {"sender": sender, "recipients": selected,
              "variants": {kind: variants[kind] for kind in sorted(kinds)}}
    for message in frozen["variants"].values():
        for key in ("subject", "text", "html"):
            if not isinstance(message.get(key), str) or not message[key].strip():
                raise ValueError("Subject, text and HTML are required")
        if "\n" in message["subject"] or "\r" in message["subject"]:
            raise ValueError("Invalid subject")
    payload = json.dumps(frozen, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return payload, hashlib.sha256(payload.encode()).hexdigest()


def sendgrid_payload(sender, message, recipients, *, sandbox=True):
    """Create private envelopes, tagged only with opaque, generated row IDs."""
    addresses = [r["email"].casefold() for r in recipients]
    if not 1 <= len(addresses) <= 50 or len(addresses) != len(set(addresses)):
        raise ValueError("Send at most 50 distinct addresses per request")
    if not email_valid(sender) or not all(email_valid(r["email"]) for r in recipients):
        raise ValueError("Invalid sender or recipient")
    return {
        "from": {"email": sender}, "subject": message["subject"],
        "content": [{"type": "text/plain", "value": message["text"]},
                    {"type": "text/html", "value": message["html"]}],
        "personalizations": [{"to": [{"email": r["email"]}],
                              "custom_args": {"moogle_message_id": r["message_id"]}}
                             for r in recipients],
        "mail_settings": {"sandbox_mode": {"enable": sandbox}},
        "tracking_settings": {"open_tracking": {"enable": False},
                              "click_tracking": {"enable": False, "enable_text": False}},
    }
