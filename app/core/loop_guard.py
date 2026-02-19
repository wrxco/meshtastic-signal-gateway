from __future__ import annotations

from app.core.models import MessageEnvelope
from app.storage.db import GatewayDatabase


class LoopGuard:
    def __init__(self, db: GatewayDatabase) -> None:
        self._db = db

    def seen_or_mark(self, message: MessageEnvelope) -> bool:
        if self._db.has_seen(message.external_id):
            return True
        self._db.mark_seen(message.external_id, message.source.value)
        return False
