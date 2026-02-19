from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum


class MessageSource(str, Enum):
    MESH = "mesh"
    SIGNAL = "signal"


@dataclass(slots=True)
class MessageEnvelope:
    source: MessageSource
    source_id: str
    destination_id: str
    sender_id: str
    sender_name: str | None
    body: str
    external_id: str
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def to_dict(self) -> dict:
        return {
            "source": self.source.value,
            "source_id": self.source_id,
            "destination_id": self.destination_id,
            "sender_id": self.sender_id,
            "sender_name": self.sender_name,
            "body": self.body,
            "external_id": self.external_id,
            "created_at": self.created_at.isoformat(),
        }

    @classmethod
    def from_dict(cls, raw: dict) -> "MessageEnvelope":
        created_at_raw = raw.get("created_at")
        if isinstance(created_at_raw, str):
            created_at = datetime.fromisoformat(created_at_raw)
        else:
            created_at = datetime.now(timezone.utc)

        return cls(
            source=MessageSource(raw["source"]),
            source_id=str(raw["source_id"]),
            destination_id=str(raw["destination_id"]),
            sender_id=str(raw["sender_id"]),
            sender_name=raw.get("sender_name"),
            body=str(raw["body"]),
            external_id=str(raw["external_id"]),
            created_at=created_at,
        )
