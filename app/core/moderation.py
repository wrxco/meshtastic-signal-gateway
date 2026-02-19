from __future__ import annotations

import asyncio
import json
import logging
from typing import Protocol

from app.core.metrics import MetricsRegistry
from app.core.models import MessageEnvelope, MessageSource
from app.storage.db import GatewayDatabase


class MessageSink(Protocol):
    async def send(self, message: MessageEnvelope) -> None:
        ...


class ModerationDispatcher:
    def __init__(
        self,
        *,
        db: GatewayDatabase,
        mesh_sink: MessageSink,
        signal_sink: MessageSink,
        poll_interval_seconds: float = 2.0,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self._db = db
        self._mesh_sink = mesh_sink
        self._signal_sink = signal_sink
        self._poll_interval_seconds = poll_interval_seconds
        self._running = False
        self._logger = logging.getLogger("gateway.moderation")
        self._metrics = metrics

    async def run(self) -> None:
        self._running = True
        if self._metrics:
            self._metrics.set_gauge("gateway_moderation_dispatcher_up", 1.0)
        self._logger.info("Moderation dispatcher started")
        while self._running:
            await self.dispatch_approved_once()
            await asyncio.sleep(self._poll_interval_seconds)

    async def stop(self) -> None:
        self._running = False
        if self._metrics:
            self._metrics.set_gauge("gateway_moderation_dispatcher_up", 0.0)

    async def dispatch_approved_once(self) -> int:
        approved_rows = self._db.list_moderation("approved")
        if self._metrics:
            self._metrics.set_gauge(
                "gateway_moderation_queue_entries",
                float(len(self._db.list_moderation("pending"))),
                labels={"status": "pending"},
            )
            self._metrics.set_gauge(
                "gateway_moderation_queue_entries",
                float(len(approved_rows)),
                labels={"status": "approved"},
            )
            self._metrics.set_gauge(
                "gateway_moderation_queue_entries",
                float(len(self._db.list_moderation("failed"))),
                labels={"status": "failed"},
            )
        dispatched_count = 0

        for row in approved_rows:
            queue_id = int(row["id"])
            claimed = self._db.transition_moderation_status(
                queue_id,
                from_status="approved",
                to_status="dispatching",
            )
            if not claimed:
                continue

            try:
                payload = json.loads(row["payload_json"])
                message = MessageEnvelope.from_dict(payload)
                await self._send_approved_message(message)
            except Exception as exc:
                self._db.update_moderation_status(queue_id, "failed")
                self._db.audit("moderation_dispatch_failed", f"id={queue_id} error={exc}")
                if self._metrics:
                    self._metrics.inc("gateway_moderation_dispatch_failures_total")
                self._logger.exception("Failed dispatch for moderation id=%s", queue_id)
                continue

            self._db.update_moderation_status(queue_id, "dispatched")
            self._db.audit("moderation_dispatched", f"id={queue_id}")
            if self._metrics:
                self._metrics.inc("gateway_moderation_dispatched_total")
            dispatched_count += 1

        return dispatched_count

    async def _send_approved_message(self, message: MessageEnvelope) -> None:
        if message.source == MessageSource.SIGNAL:
            await self._mesh_sink.send(message)
            return

        await self._signal_sink.send(message)
