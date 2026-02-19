import time

from app.storage.db import GatewayDatabase


def test_db_prune_expired_records_removes_old_entries(tmp_path):
    db = GatewayDatabase(str(tmp_path / "gateway.db"))
    now_epoch = int(time.time())
    old_epoch = now_epoch - (40 * 86400)

    db._conn.execute(  # noqa: SLF001
        "INSERT INTO seen_messages (external_id, source, first_seen_at) VALUES (?, ?, ?)",
        ("old-seen", "signal", old_epoch),
    )
    db._conn.execute(  # noqa: SLF001
        """
        INSERT INTO moderation_queue
        (external_id, source, payload_json, status, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        ("old-mod", "signal", "{}", "dispatched", old_epoch, old_epoch),
    )
    db._conn.execute(  # noqa: SLF001
        "INSERT INTO audit_log (event_type, detail, created_at) VALUES (?, ?, ?)",
        ("event", "old", old_epoch),
    )
    db._conn.commit()  # noqa: SLF001

    deleted = db.prune_expired_records(
        now_epoch=now_epoch,
        seen_message_ttl_days=7,
        moderation_history_ttl_days=30,
        audit_log_ttl_days=30,
    )

    assert deleted["seen_messages"] == 1
    assert deleted["moderation_queue"] == 1
    assert deleted["audit_log"] == 1
    assert db.has_seen("old-seen") is False
    assert db.list_moderation("dispatched") == []

    db.close()
