from __future__ import annotations

import json

from app.storage.db import GatewayDatabase


class AdminAPI:
    def __init__(self, db: GatewayDatabase) -> None:
        self._db = db

    def list_pending(self) -> list[dict]:
        pending_rows = self._db.list_moderation("pending")
        result = []
        for row in pending_rows:
            item = dict(row)
            item["payload"] = json.loads(item["payload_json"])
            result.append(item)
        return result

    def approve(self, queue_id: int) -> bool:
        changed = self._db.transition_moderation_status(
            queue_id,
            from_status="pending",
            to_status="approved",
        )
        if changed:
            self._db.audit("moderation_approved", f"queue_id={queue_id}")
        return changed

    def reject(self, queue_id: int) -> bool:
        changed = self._db.transition_moderation_status(
            queue_id,
            from_status="pending",
            to_status="rejected",
        )
        if changed:
            self._db.audit("moderation_rejected", f"queue_id={queue_id}")
        return changed
