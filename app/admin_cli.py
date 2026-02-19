from __future__ import annotations

import argparse
import json

from app.api.admin_api import AdminAPI
from app.core.config import load_config
from app.storage.db import GatewayDatabase


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Moderation admin CLI")
    parser.add_argument("--config", required=True, help="Path to gateway config YAML")

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("pending", help="List pending moderation entries")

    status_parser = subparsers.add_parser("status", help="List entries by moderation status")
    status_parser.add_argument("value", help="Status value, e.g. pending|approved|dispatched|rejected|failed")

    approve_parser = subparsers.add_parser("approve", help="Approve moderation entry")
    approve_parser.add_argument("queue_id", type=int)

    reject_parser = subparsers.add_parser("reject", help="Reject moderation entry")
    reject_parser.add_argument("queue_id", type=int)

    return parser.parse_args()


def _print_rows(rows: list[dict]) -> None:
    if not rows:
        print("[]")
        return
    print(json.dumps(rows, indent=2, sort_keys=True))


def main() -> None:
    args = parse_args()
    config = load_config(args.config)

    db = GatewayDatabase(config.storage.sqlite_path)
    try:
        api = AdminAPI(db)

        if args.command == "pending":
            _print_rows(api.list_pending())
            return

        if args.command == "status":
            rows = [dict(row) for row in db.list_moderation(args.value)]
            _print_rows(rows)
            return

        if args.command == "approve":
            changed = api.approve(args.queue_id)
            print("approved" if changed else "not_changed")
            return

        if args.command == "reject":
            changed = api.reject(args.queue_id)
            print("rejected" if changed else "not_changed")
            return

    finally:
        db.close()


if __name__ == "__main__":
    main()
