"""Operator-only retention utility. Never scheduled and never sends email."""
import argparse
import json
import os
from pathlib import Path

from customer_comms_queue import Queue


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace-days", required=True, type=int)
    parser.add_argument("--campaign-days", required=True, type=int)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--confirmed-no-hold", action="store_true")
    args = parser.parse_args()
    if args.apply and (not args.confirmed_no_hold or os.getenv("CUSTOMER_COMMS_RETENTION_HOLD", "1") != "0"):
        parser.error("Apply requires confirmed no hold and CUSTOMER_COMMS_RETENTION_HOLD=0")
    service = os.getenv("RENDER_SERVICE_ID")
    if not service or service != os.getenv("CUSTOMER_COMMS_SERVICE_ID"):
        parser.error("Run only on the configured Customer Communications service")
    directory = Path(os.getenv("CUSTOMER_COMMS_DATA_DIR", ""))
    path = directory / "campaigns.sqlite"
    if (not directory.is_absolute() or not directory.is_dir() or directory.stat().st_mode & 0o077
            or not path.is_file() or path.is_symlink()):
        parser.error("Existing private Customer Communications database required")
    result = Queue(path).retention(workspace_days=args.workspace_days,
                                   campaign_days=args.campaign_days, apply=args.apply)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
