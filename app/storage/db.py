from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path

from app.core.models import MessageEnvelope


class GatewayDatabase:
    def __init__(self, sqlite_path: str) -> None:
        path = Path(sqlite_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(path)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS seen_messages (
                external_id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                first_seen_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS moderation_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                external_id TEXT UNIQUE NOT NULL,
                source TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS signal_allowlist (
                member_id TEXT PRIMARY KEY,
                added_by TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS signal_admins (
                member_id TEXT PRIMARY KEY,
                added_by TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runtime_settings (
                setting_key TEXT PRIMARY KEY,
                setting_value TEXT NOT NULL,
                updated_by TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                detail TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            """
        )
        self._conn.commit()

    def has_seen(self, external_id: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM seen_messages WHERE external_id = ?", (external_id,)
        ).fetchone()
        return row is not None

    def mark_seen(self, external_id: str, source: str) -> None:
        self._conn.execute(
            """
            INSERT OR IGNORE INTO seen_messages (external_id, source, first_seen_at)
            VALUES (?, ?, ?)
            """,
            (external_id, source, int(time.time())),
        )
        self._conn.commit()

    def enqueue_for_moderation(self, message: MessageEnvelope) -> int:
        payload = message.to_dict()
        now = int(time.time())

        self._conn.execute(
            """
            INSERT OR IGNORE INTO moderation_queue
            (external_id, source, payload_json, status, created_at, updated_at)
            VALUES (?, ?, ?, 'pending', ?, ?)
            """,
            (message.external_id, message.source.value, json.dumps(payload), now, now),
        )
        self._conn.commit()

        row = self._conn.execute(
            "SELECT id FROM moderation_queue WHERE external_id = ?", (message.external_id,)
        ).fetchone()
        return int(row["id"])

    def list_moderation(self, status: str = "pending") -> list[sqlite3.Row]:
        rows = self._conn.execute(
            """
            SELECT id, external_id, source, payload_json, status, created_at, updated_at
            FROM moderation_queue
            WHERE status = ?
            ORDER BY id ASC
            """,
            (status,),
        ).fetchall()
        return list(rows)

    def update_moderation_status(self, queue_id: int, status: str) -> None:
        now = int(time.time())
        self._conn.execute(
            "UPDATE moderation_queue SET status = ?, updated_at = ? WHERE id = ?",
            (status, now, queue_id),
        )
        self._conn.commit()

    def transition_moderation_status(
        self,
        queue_id: int,
        *,
        from_status: str,
        to_status: str,
    ) -> bool:
        now = int(time.time())
        cursor = self._conn.execute(
            """
            UPDATE moderation_queue
            SET status = ?, updated_at = ?
            WHERE id = ? AND status = ?
            """,
            (to_status, now, queue_id, from_status),
        )
        self._conn.commit()
        return cursor.rowcount > 0

    def get_moderation_item(self, queue_id: int) -> sqlite3.Row | None:
        row = self._conn.execute(
            """
            SELECT id, external_id, source, payload_json, status, created_at, updated_at
            FROM moderation_queue
            WHERE id = ?
            """,
            (queue_id,),
        ).fetchone()
        return row

    def list_signal_allowlist(self) -> list[str]:
        rows = self._conn.execute(
            """
            SELECT member_id
            FROM signal_allowlist
            ORDER BY member_id ASC
            """
        ).fetchall()
        return [str(row["member_id"]) for row in rows]

    def add_signal_allowlist_member(self, member_id: str, *, added_by: str) -> bool:
        cursor = self._conn.execute(
            """
            INSERT OR IGNORE INTO signal_allowlist (member_id, added_by, created_at)
            VALUES (?, ?, ?)
            """,
            (member_id, added_by, int(time.time())),
        )
        self._conn.commit()
        return cursor.rowcount > 0

    def remove_signal_allowlist_member(self, member_id: str) -> bool:
        cursor = self._conn.execute(
            "DELETE FROM signal_allowlist WHERE member_id = ?",
            (member_id,),
        )
        self._conn.commit()
        return cursor.rowcount > 0

    def list_signal_admin_members(self) -> list[str]:
        rows = self._conn.execute(
            """
            SELECT member_id
            FROM signal_admins
            ORDER BY member_id ASC
            """
        ).fetchall()
        return [str(row["member_id"]) for row in rows]

    def add_signal_admin_member(self, member_id: str, *, added_by: str) -> bool:
        cursor = self._conn.execute(
            """
            INSERT OR IGNORE INTO signal_admins (member_id, added_by, created_at)
            VALUES (?, ?, ?)
            """,
            (member_id, added_by, int(time.time())),
        )
        self._conn.commit()
        return cursor.rowcount > 0

    def remove_signal_admin_member(self, member_id: str) -> bool:
        cursor = self._conn.execute(
            "DELETE FROM signal_admins WHERE member_id = ?",
            (member_id,),
        )
        self._conn.commit()
        return cursor.rowcount > 0

    def upsert_runtime_setting(self, setting_key: str, setting_value: str, *, updated_by: str) -> None:
        self._conn.execute(
            """
            INSERT INTO runtime_settings (setting_key, setting_value, updated_by, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(setting_key) DO UPDATE SET
              setting_value=excluded.setting_value,
              updated_by=excluded.updated_by,
              updated_at=excluded.updated_at
            """,
            (setting_key, setting_value, updated_by, int(time.time())),
        )
        self._conn.commit()

    def delete_runtime_setting(self, setting_key: str) -> bool:
        cursor = self._conn.execute(
            "DELETE FROM runtime_settings WHERE setting_key = ?",
            (setting_key,),
        )
        self._conn.commit()
        return cursor.rowcount > 0

    def list_runtime_settings(self, prefix: str = "") -> dict[str, str]:
        if prefix:
            rows = self._conn.execute(
                """
                SELECT setting_key, setting_value
                FROM runtime_settings
                WHERE setting_key LIKE ?
                ORDER BY setting_key ASC
                """,
                (f"{prefix}%",),
            ).fetchall()
        else:
            rows = self._conn.execute(
                """
                SELECT setting_key, setting_value
                FROM runtime_settings
                ORDER BY setting_key ASC
                """
            ).fetchall()
        return {str(row["setting_key"]): str(row["setting_value"]) for row in rows}

    def audit(self, event_type: str, detail: str) -> None:
        self._conn.execute(
            "INSERT INTO audit_log (event_type, detail, created_at) VALUES (?, ?, ?)",
            (event_type, detail, int(time.time())),
        )
        self._conn.commit()

    def prune_expired_records(
        self,
        *,
        now_epoch: int,
        seen_message_ttl_days: int,
        moderation_history_ttl_days: int,
        audit_log_ttl_days: int,
    ) -> dict[str, int]:
        seen_cutoff = now_epoch - (seen_message_ttl_days * 86400)
        moderation_cutoff = now_epoch - (moderation_history_ttl_days * 86400)
        audit_cutoff = now_epoch - (audit_log_ttl_days * 86400)

        deleted_seen = self._conn.execute(
            "DELETE FROM seen_messages WHERE first_seen_at < ?",
            (seen_cutoff,),
        ).rowcount
        deleted_moderation = self._conn.execute(
            """
            DELETE FROM moderation_queue
            WHERE updated_at < ?
              AND status IN ('dispatched', 'rejected', 'failed')
            """,
            (moderation_cutoff,),
        ).rowcount
        deleted_audit = self._conn.execute(
            "DELETE FROM audit_log WHERE created_at < ?",
            (audit_cutoff,),
        ).rowcount
        self._conn.commit()
        return {
            "seen_messages": int(deleted_seen),
            "moderation_queue": int(deleted_moderation),
            "audit_log": int(deleted_audit),
        }

    def close(self) -> None:
        self._conn.close()
