import asyncio

from app.api.admin_api import AdminAPI
from app.core.moderation import ModerationDispatcher
from app.core.models import MessageEnvelope, MessageSource
from app.storage.db import GatewayDatabase


class FakeSink:
    def __init__(self):
        self.messages = []

    async def send(self, message):
        self.messages.append(message)


def test_dispatcher_forwards_approved_signal_message_to_mesh(tmp_path):
    db = GatewayDatabase(str(tmp_path / "gateway.db"))
    admin = AdminAPI(db)
    mesh_sink = FakeSink()
    signal_sink = FakeSink()

    queued_id = db.enqueue_for_moderation(
        MessageEnvelope(
            source=MessageSource.SIGNAL,
            source_id="group-1",
            destination_id="mesh-channel-0",
            sender_id="+15550001",
            sender_name="Alice",
            body="from signal",
            external_id="sig-1",
        )
    )

    assert admin.approve(queued_id) is True

    dispatcher = ModerationDispatcher(db=db, mesh_sink=mesh_sink, signal_sink=signal_sink)
    dispatched_count = asyncio.run(dispatcher.dispatch_approved_once())

    assert dispatched_count == 1
    assert len(mesh_sink.messages) == 1
    assert len(signal_sink.messages) == 0
    assert db.get_moderation_item(queued_id)["status"] == "dispatched"

    db.close()


def test_dispatcher_forwards_approved_mesh_message_to_signal(tmp_path):
    db = GatewayDatabase(str(tmp_path / "gateway.db"))
    admin = AdminAPI(db)
    mesh_sink = FakeSink()
    signal_sink = FakeSink()

    queued_id = db.enqueue_for_moderation(
        MessageEnvelope(
            source=MessageSource.MESH,
            source_id="mesh-channel-0",
            destination_id="signal-group",
            sender_id="!node",
            sender_name="Node1",
            body="from mesh",
            external_id="mesh-1",
        )
    )

    assert admin.approve(queued_id) is True

    dispatcher = ModerationDispatcher(db=db, mesh_sink=mesh_sink, signal_sink=signal_sink)
    dispatched_count = asyncio.run(dispatcher.dispatch_approved_once())

    assert dispatched_count == 1
    assert len(signal_sink.messages) == 1
    assert len(mesh_sink.messages) == 0
    assert db.get_moderation_item(queued_id)["status"] == "dispatched"

    db.close()


def test_admin_approve_only_from_pending(tmp_path):
    db = GatewayDatabase(str(tmp_path / "gateway.db"))
    admin = AdminAPI(db)

    queued_id = db.enqueue_for_moderation(
        MessageEnvelope(
            source=MessageSource.SIGNAL,
            source_id="group-1",
            destination_id="mesh-channel-0",
            sender_id="+15550001",
            sender_name="Alice",
            body="from signal",
            external_id="sig-2",
        )
    )

    assert admin.approve(queued_id) is True
    assert admin.approve(queued_id) is False

    db.close()
