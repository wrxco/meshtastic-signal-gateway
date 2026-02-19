from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from app.core.config import ModerationConfig, PolicyConfig
from app.core.models import MessageEnvelope, MessageSource


@dataclass(slots=True)
class PolicyDecision:
    allow: bool
    reason: str
    needs_approval: bool = False


class PolicyEngine:
    def __init__(self, policy: PolicyConfig, moderation: ModerationConfig, mode: str) -> None:
        self._policy = policy
        self._moderation = moderation
        self._mode = mode
        self._static_allowed_signal_members = {
            item.strip()
            for item in policy.allowed_signal_members
            if isinstance(item, str) and item.strip()
        }
        self._dynamic_allowed_signal_members: set[str] = set()
        self._signal_admin_members = {
            item.strip()
            for item in policy.signal_admin_members
            if isinstance(item, str) and item.strip()
        }
        self._dynamic_signal_admin_members: set[str] = set()

    def merge_dynamic_allowed_signal_members(self, members: list[str]) -> None:
        for member in members:
            if isinstance(member, str) and member.strip():
                self._dynamic_allowed_signal_members.add(member.strip())

    def list_allowed_signal_members(self) -> list[str]:
        return sorted(self._effective_allowed_signal_members())

    def _effective_allowed_signal_members(self) -> set[str]:
        return self._static_allowed_signal_members | self._dynamic_allowed_signal_members

    def is_signal_admin(self, sender_id: str) -> bool:
        if not self._effective_signal_admin_members():
            return False
        return sender_id in self._effective_signal_admin_members()

    def _effective_signal_admin_members(self) -> set[str]:
        return self._signal_admin_members | self._dynamic_signal_admin_members

    def merge_dynamic_signal_admin_members(self, members: list[str]) -> None:
        for member in members:
            if isinstance(member, str) and member.strip():
                self._dynamic_signal_admin_members.add(member.strip())

    def list_signal_admin_members(self) -> list[str]:
        return sorted(self._effective_signal_admin_members())

    def add_dynamic_signal_admin_member(self, member_id: str) -> str:
        normalized = member_id.strip()
        if not normalized:
            return "invalid_member_id"
        if normalized in self._signal_admin_members:
            return "already_admin_static"
        if normalized in self._dynamic_signal_admin_members:
            return "already_admin_dynamic"
        self._dynamic_signal_admin_members.add(normalized)
        return "added"

    def remove_dynamic_signal_admin_member(self, member_id: str) -> str:
        normalized = member_id.strip()
        if not normalized:
            return "invalid_member_id"
        if normalized in self._signal_admin_members:
            return "managed_by_config"
        if normalized not in self._dynamic_signal_admin_members:
            return "not_found"
        if len(self._effective_signal_admin_members()) <= 1:
            return "last_admin"
        self._dynamic_signal_admin_members.remove(normalized)
        return "removed"

    def add_dynamic_allowed_signal_member(self, member_id: str) -> str:
        normalized = member_id.strip()
        if not normalized:
            return "invalid_member_id"
        if normalized in self._static_allowed_signal_members:
            return "already_allowed_static"
        if normalized in self._dynamic_allowed_signal_members:
            return "already_allowed_dynamic"
        self._dynamic_allowed_signal_members.add(normalized)
        return "added"

    def remove_dynamic_allowed_signal_member(self, member_id: str) -> str:
        normalized = member_id.strip()
        if not normalized:
            return "invalid_member_id"
        if normalized in self._static_allowed_signal_members:
            return "managed_by_config"
        if normalized not in self._dynamic_allowed_signal_members:
            return "not_found"
        self._dynamic_allowed_signal_members.remove(normalized)
        return "removed"

    def evaluate(self, message: MessageEnvelope) -> PolicyDecision:
        if message.source == MessageSource.MESH and not self._policy.mesh_to_signal:
            return PolicyDecision(allow=False, reason="mesh_to_signal disabled")

        if message.source == MessageSource.SIGNAL and not self._policy.signal_to_mesh:
            return PolicyDecision(allow=False, reason="signal_to_mesh disabled")

        if (
            message.source == MessageSource.SIGNAL
            and self._effective_allowed_signal_members()
            and message.sender_id not in self._effective_allowed_signal_members()
        ):
            return PolicyDecision(allow=False, reason="sender not in allowlist")

        if self._in_quiet_hours(datetime.now()):
            return PolicyDecision(allow=False, reason="inside quiet hours")

        if self._mode == "conservative":
            if (
                message.source == MessageSource.SIGNAL
                and self._moderation.require_approval_for_signal_to_mesh
            ):
                if (
                    self._moderation.auto_approve_allowlisted_signal_members
                    and self._effective_allowed_signal_members()
                    and message.sender_id in self._effective_allowed_signal_members()
                ):
                    return PolicyDecision(allow=True, reason="allowlisted sender auto-approved")
                return PolicyDecision(
                    allow=True,
                    reason="requires moderator approval",
                    needs_approval=True,
                )

            if (
                message.source == MessageSource.MESH
                and self._moderation.require_approval_for_mesh_to_signal
            ):
                return PolicyDecision(
                    allow=True,
                    reason="requires moderator approval",
                    needs_approval=True,
                )

        return PolicyDecision(allow=True, reason="allowed")

    def _in_quiet_hours(self, now: datetime) -> bool:
        if not self._policy.quiet_hours_local:
            return False

        try:
            start_raw, end_raw = self._policy.quiet_hours_local.split("-")
            start_hour, start_min = [int(v) for v in start_raw.split(":")]
            end_hour, end_min = [int(v) for v in end_raw.split(":")]
        except (ValueError, TypeError):
            return False

        start = start_hour * 60 + start_min
        end = end_hour * 60 + end_min
        current = now.hour * 60 + now.minute

        if start <= end:
            return start <= current <= end

        # Overnight window, e.g. 22:00-06:00
        return current >= start or current <= end
