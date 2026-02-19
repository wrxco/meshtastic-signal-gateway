from app.core.loop_guard import LoopGuard
from app.core.models import MessageEnvelope, MessageSource
from app.storage.db import GatewayDatabase


def test_loop_guard_marks_and_detects_duplicates(tmp_path):
    db = GatewayDatabase(str(tmp_path / "gateway.db"))
    guard = LoopGuard(db)

    msg = MessageEnvelope(
        source=MessageSource.MESH,
        source_id="mesh-chan-0",
        destination_id="signal-group",
        sender_id="!abc",
        sender_name="Node A",
        body="hello",
        external_id="mesh:12345",
    )

    assert guard.seen_or_mark(msg) is False
    assert guard.seen_or_mark(msg) is True

    db.close()
