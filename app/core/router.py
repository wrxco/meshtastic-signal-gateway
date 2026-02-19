from __future__ import annotations

import json
import re
import shlex
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Protocol

from app.core.config import MeshtasticConfig
from app.core.loop_guard import LoopGuard
from app.core.metrics import MetricsRegistry
from app.core.models import MessageEnvelope, MessageSource
from app.core.policy import PolicyEngine
from app.core.rate_limit import SlidingWindowRateLimiter
from app.storage.db import GatewayDatabase


class MessageSink(Protocol):
    async def send(self, message: MessageEnvelope) -> None:
        ...


class SignalAdminQuery(Protocol):
    async def list_group_members(self) -> list[dict]:
        ...


@dataclass(slots=True)
class RouteResult:
    status: str
    detail: str


class GatewayRouter:
    def __init__(
        self,
        *,
        db: GatewayDatabase,
        loop_guard: LoopGuard,
        policy: PolicyEngine,
        rate_limiter: SlidingWindowRateLimiter,
        mesh_sink: MessageSink,
        signal_sink: MessageSink,
        meshtastic_config: MeshtasticConfig | None = None,
        restart_gateway: Callable[[], None] | None = None,
        restart_cooldown_seconds: int = 120,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self._db = db
        self._loop_guard = loop_guard
        self._policy = policy
        self._rate_limiter = rate_limiter
        self._mesh_sink = mesh_sink
        self._signal_sink = signal_sink
        config = meshtastic_config or MeshtasticConfig()
        self._meshtastic_config = config
        self._base_mqtt_settings = {
            "meshtastic.mqtt_host": config.mqtt_host,
            "meshtastic.mqtt_port": str(config.mqtt_port),
            "meshtastic.mqtt_root_topic": config.mqtt_root_topic,
            "meshtastic.mqtt_channel_global_id": config.mqtt_channel_global_id,
            "meshtastic.mqtt_psks": json.dumps(config.mqtt_psks),
        }
        self._base_relay_settings = {
            "relay.signal_prefix_enabled": "true" if config.prepend_signal_sender else "false",
        }
        self._restart_gateway = restart_gateway
        self._restart_cooldown_seconds = max(0, restart_cooldown_seconds)
        self._last_restart_requested_at = 0.0
        self._metrics = metrics

    async def route_inbound(self, message: MessageEnvelope) -> RouteResult:
        if self._metrics:
            self._metrics.inc(
                "gateway_messages_in_total",
                labels={"source": message.source.value},
            )

        if self._loop_guard.seen_or_mark(message):
            self._db.audit("duplicate", f"Ignored duplicate message: {message.external_id}")
            if self._metrics:
                self._metrics.inc("gateway_route_results_total", labels={"status": "duplicate"})
            return RouteResult(status="duplicate", detail="already seen")

        if not self._rate_limiter.allow(message.sender_id):
            self._db.audit("rate_limited", f"Sender over limit: {message.sender_id}")
            if self._metrics:
                self._metrics.inc("gateway_route_results_total", labels={"status": "rate_limited"})
            return RouteResult(status="rate_limited", detail="sender exceeded rate limit")

        command_result = await self._handle_signal_admin_command(message)
        if command_result is not None:
            if self._metrics:
                self._metrics.inc("gateway_route_results_total", labels={"status": command_result.status})
            return command_result

        decision = self._policy.evaluate(message)
        if not decision.allow:
            self._db.audit("blocked", decision.reason)
            if self._metrics:
                self._metrics.inc("gateway_route_results_total", labels={"status": "blocked"})
            return RouteResult(status="blocked", detail=decision.reason)

        if decision.needs_approval:
            queue_id = self._db.enqueue_for_moderation(message)
            self._db.audit("queued", f"Queued for moderation: id={queue_id}")
            if self._metrics:
                self._metrics.inc("gateway_route_results_total", labels={"status": "queued"})
            return RouteResult(status="queued", detail=f"moderation id {queue_id}")

        if message.source == MessageSource.MESH:
            await self._signal_sink.send(message)
            self._db.audit("forwarded", f"mesh -> signal ({message.external_id})")
            if self._metrics:
                self._metrics.inc("gateway_route_results_total", labels={"status": "forwarded"})
                self._metrics.inc("gateway_forwarded_total", labels={"direction": "mesh_to_signal"})
            return RouteResult(status="forwarded", detail="mesh -> signal")

        await self._mesh_sink.send(message)
        self._db.audit("forwarded", f"signal -> mesh ({message.external_id})")
        if self._metrics:
            self._metrics.inc("gateway_route_results_total", labels={"status": "forwarded"})
            self._metrics.inc("gateway_forwarded_total", labels={"direction": "signal_to_mesh"})
        return RouteResult(status="forwarded", detail="signal -> mesh")

    async def _handle_signal_admin_command(self, message: MessageEnvelope) -> RouteResult | None:
        if message.source != MessageSource.SIGNAL:
            return None

        command_body = message.body.strip()
        if not re.match(r"^/gw(?:\s|$)", command_body):
            return None

        if not self._policy.is_signal_admin(message.sender_id):
            self._db.audit("admin_command_denied", f"sender={message.sender_id} command={command_body}")
            await self._send_admin_reply(message, "Not authorized for gateway admin commands.")
            return RouteResult(status="blocked", detail="admin command denied")

        try:
            tokens = shlex.split(command_body)
        except ValueError:
            await self._send_admin_reply(message, "Invalid command syntax. Use: /gw help")
            return RouteResult(status="admin_command", detail="invalid syntax")
        if not tokens or tokens[0] != "/gw":
            await self._send_admin_reply(message, "Unknown command. Use: /gw help")
            return RouteResult(status="admin_command", detail="unknown command")

        if len(tokens) == 1 or (len(tokens) == 2 and tokens[1] == "help"):
            await self._send_admin_reply(
                message,
                (
                    "Commands: /gw allowlist list|add|remove, "
                    "/gw admin list|add|remove, /gw members list, /gw mqtt show|set|clear, "
                    "/gw relay show|set|clear, /gw gateway restart"
                ),
            )
            return RouteResult(status="admin_command", detail="help")

        if len(tokens) >= 3 and tokens[1] == "allowlist" and tokens[2] == "list":
            members = self._policy.list_allowed_signal_members()
            if not members:
                await self._send_admin_reply(message, "Allowlist is empty.")
                return RouteResult(status="admin_command", detail="allowlist listed (empty)")
            lines = "\n".join(f"- {member}" for member in members)
            await self._send_admin_reply(message, f"Allowlist:\n{lines}")
            return RouteResult(status="admin_command", detail=f"allowlist listed ({len(members)})")

        if len(tokens) >= 4 and tokens[1] == "allowlist" and tokens[2] == "add":
            member_id, resolve_error = await self._resolve_member_reference(tokens[3].strip())
            if resolve_error:
                await self._send_admin_reply(message, resolve_error)
                return RouteResult(status="admin_command", detail="allowlist add unresolved reference")
            result = self._policy.add_dynamic_allowed_signal_member(member_id)
            if result == "invalid_member_id":
                await self._send_admin_reply(message, "Invalid member id.")
                return RouteResult(status="admin_command", detail="allowlist add invalid")
            if result in {"already_allowed_static", "already_allowed_dynamic"}:
                await self._send_admin_reply(message, f"Already allowed: {member_id}")
                return RouteResult(status="admin_command", detail="allowlist add duplicate")
            self._db.add_signal_allowlist_member(member_id, added_by=message.sender_id)
            self._db.audit("allowlist_added", f"member={member_id} by={message.sender_id}")
            await self._send_admin_reply(message, f"Added to allowlist: {member_id}")
            return RouteResult(status="admin_command", detail="allowlist add success")

        if len(tokens) >= 4 and tokens[1] == "allowlist" and tokens[2] == "remove":
            member_id = tokens[3].strip()
            result = self._policy.remove_dynamic_allowed_signal_member(member_id)
            if result == "invalid_member_id":
                await self._send_admin_reply(message, "Invalid member id.")
                return RouteResult(status="admin_command", detail="allowlist remove invalid")
            if result == "managed_by_config":
                await self._send_admin_reply(
                    message,
                    f"Cannot remove {member_id} because it is defined in config.",
                )
                return RouteResult(status="admin_command", detail="allowlist remove config-managed")
            if result == "not_found":
                await self._send_admin_reply(message, f"Not found in dynamic allowlist: {member_id}")
                return RouteResult(status="admin_command", detail="allowlist remove missing")
            self._db.remove_signal_allowlist_member(member_id)
            self._db.audit("allowlist_removed", f"member={member_id} by={message.sender_id}")
            await self._send_admin_reply(message, f"Removed from allowlist: {member_id}")
            return RouteResult(status="admin_command", detail="allowlist remove success")

        if len(tokens) >= 2 and tokens[1] == "mqtt":
            return await self._handle_mqtt_admin_command(message, tokens)

        if len(tokens) >= 2 and tokens[1] == "relay":
            return await self._handle_relay_admin_command(message, tokens)

        if len(tokens) >= 2 and tokens[1] == "admin":
            return await self._handle_admin_members_command(message, tokens)

        if len(tokens) >= 3 and tokens[1] == "members" and tokens[2] == "list":
            return await self._handle_members_list_command(message)

        if len(tokens) >= 3 and tokens[1] == "gateway" and tokens[2] == "restart":
            now = time.time()
            if (
                self._restart_cooldown_seconds > 0
                and now - self._last_restart_requested_at < self._restart_cooldown_seconds
            ):
                seconds_left = int(
                    self._restart_cooldown_seconds - (now - self._last_restart_requested_at)
                )
                if seconds_left < 1:
                    seconds_left = 1
                await self._send_admin_reply(
                    message,
                    f"Restart cooldown active. Retry in {seconds_left}s.",
                )
                return RouteResult(status="admin_command", detail="gateway restart cooldown")

            self._last_restart_requested_at = now
            await self._send_admin_reply(message, "Restarting gateway to apply runtime settings.")
            if self._restart_gateway:
                self._restart_gateway()
            self._db.audit("gateway_restart_requested", f"by={message.sender_id}")
            return RouteResult(status="admin_command", detail="gateway restart requested")

        await self._send_admin_reply(message, "Unknown command. Use: /gw help")
        return RouteResult(status="admin_command", detail="unknown command")

    async def _handle_admin_members_command(
        self,
        message: MessageEnvelope,
        tokens: list[str],
    ) -> RouteResult:
        if len(tokens) == 2 or (len(tokens) == 3 and tokens[2] == "help"):
            await self._send_admin_reply(
                message,
                "Admins: /gw admin list | /gw admin add <member_id> | /gw admin remove <member_id>",
            )
            return RouteResult(status="admin_command", detail="admin help")

        if len(tokens) >= 3 and tokens[2] == "list":
            admins = self._policy.list_signal_admin_members()
            if not admins:
                await self._send_admin_reply(message, "No admins configured.")
                return RouteResult(status="admin_command", detail="admin list empty")
            lines = "\n".join(f"- {member}" for member in admins)
            await self._send_admin_reply(message, f"Admins:\n{lines}")
            return RouteResult(status="admin_command", detail=f"admin list ({len(admins)})")

        if len(tokens) >= 4 and tokens[2] == "add":
            member_id, resolve_error = await self._resolve_member_reference(tokens[3].strip())
            if resolve_error:
                await self._send_admin_reply(message, resolve_error)
                return RouteResult(status="admin_command", detail="admin add unresolved reference")
            result = self._policy.add_dynamic_signal_admin_member(member_id)
            if result == "invalid_member_id":
                await self._send_admin_reply(message, "Invalid member id.")
                return RouteResult(status="admin_command", detail="admin add invalid")
            if result in {"already_admin_static", "already_admin_dynamic"}:
                await self._send_admin_reply(message, f"Already an admin: {member_id}")
                return RouteResult(status="admin_command", detail="admin add duplicate")
            self._db.add_signal_admin_member(member_id, added_by=message.sender_id)
            self._db.audit("admin_added", f"member={member_id} by={message.sender_id}")
            await self._send_admin_reply(message, f"Added admin: {member_id}")
            return RouteResult(status="admin_command", detail="admin add success")

        if len(tokens) >= 4 and tokens[2] == "remove":
            member_id = tokens[3].strip()
            result = self._policy.remove_dynamic_signal_admin_member(member_id)
            if result == "invalid_member_id":
                await self._send_admin_reply(message, "Invalid member id.")
                return RouteResult(status="admin_command", detail="admin remove invalid")
            if result == "managed_by_config":
                await self._send_admin_reply(
                    message,
                    f"Cannot remove {member_id} because it is defined in config.",
                )
                return RouteResult(status="admin_command", detail="admin remove config-managed")
            if result == "not_found":
                await self._send_admin_reply(message, f"Not found in dynamic admins: {member_id}")
                return RouteResult(status="admin_command", detail="admin remove missing")
            if result == "last_admin":
                await self._send_admin_reply(message, "Cannot remove the last remaining admin.")
                return RouteResult(status="admin_command", detail="admin remove last-admin")

            self._db.remove_signal_admin_member(member_id)
            self._db.audit("admin_removed", f"member={member_id} by={message.sender_id}")
            await self._send_admin_reply(message, f"Removed admin: {member_id}")
            return RouteResult(status="admin_command", detail="admin remove success")

        await self._send_admin_reply(message, "Unknown admin command. Use: /gw admin help")
        return RouteResult(status="admin_command", detail="admin unknown command")

    async def _handle_members_list_command(self, message: MessageEnvelope) -> RouteResult:
        signal_query = self._signal_sink
        if not hasattr(signal_query, "list_group_members"):
            await self._send_admin_reply(message, "Member listing is not available on this Signal adapter.")
            return RouteResult(status="admin_command", detail="members list unavailable")

        list_group_members = getattr(signal_query, "list_group_members")
        try:
            members = await list_group_members()
        except Exception:
            self._db.audit("members_list_failed", f"by={message.sender_id}")
            await self._send_admin_reply(message, "Failed to load members from Signal.")
            return RouteResult(status="admin_command", detail="members list failed")

        if not members:
            await self._send_admin_reply(message, "No members found for configured group.")
            return RouteResult(status="admin_command", detail="members list empty")

        lines = ["Group members:"]
        for index, member in enumerate(members, start=1):
            if not isinstance(member, dict):
                continue
            uuid = member.get("uuid")
            number = member.get("number")
            if not isinstance(uuid, str) or not uuid:
                continue
            number_text = number if isinstance(number, str) and number else "<hidden>"
            lines.append(f"- [{index}] uuid={uuid} number={number_text}")

        lines.append("Tip: use index with /gw admin add <n> or /gw allowlist add <n>.")

        await self._send_admin_reply(message, "\n".join(lines))
        self._db.audit("members_listed", f"count={len(members)} by={message.sender_id}")
        return RouteResult(status="admin_command", detail=f"members list ({len(members)})")

    async def _resolve_member_reference(self, raw_value: str) -> tuple[str, str | None]:
        reference = raw_value.strip()
        index_match = re.fullmatch(r"@?([0-9]+)", reference)
        if not index_match:
            return reference, None

        index = int(index_match.group(1))
        if index < 1:
            return "", "Member index must start at 1."

        signal_query = self._signal_sink
        if not hasattr(signal_query, "list_group_members"):
            return "", "Member lookup is unavailable on this Signal adapter."

        try:
            members = await getattr(signal_query, "list_group_members")()
        except Exception:
            return "", "Failed to load members from Signal."

        if not isinstance(members, list) or not members:
            return "", "No members found for configured group."
        if index > len(members):
            return "", f"Member index out of range. Valid range is 1-{len(members)}."

        member = members[index - 1]
        if not isinstance(member, dict):
            return "", "Selected member entry is invalid."
        member_uuid = member.get("uuid")
        if not isinstance(member_uuid, str) or not member_uuid:
            return "", "Selected member has no UUID."
        return member_uuid, None

    async def _handle_mqtt_admin_command(
        self,
        message: MessageEnvelope,
        tokens: list[str],
    ) -> RouteResult:
        if len(tokens) == 2 or (len(tokens) == 3 and tokens[2] == "help"):
            await self._send_admin_reply(
                message,
                (
                    "MQTT: /gw mqtt show | /gw mqtt set <server|port|path|channel|psk|psks> <value> | "
                    "/gw mqtt clear <server|port|path|channel|psk|psks>"
                ),
            )
            return RouteResult(status="admin_command", detail="mqtt help")

        if len(tokens) >= 3 and tokens[2] == "show":
            runtime_settings = self._db.list_runtime_settings(prefix="meshtastic.")
            effective = self._effective_mqtt_settings(runtime_settings)
            lines = [
                "MQTT settings (effective):",
                f"- server: {effective['meshtastic.mqtt_host']}",
                f"- port: {effective['meshtastic.mqtt_port']}",
                f"- path: {effective['meshtastic.mqtt_root_topic']}",
                f"- channel: {effective['meshtastic.mqtt_channel_global_id']}",
                f"- psks: {effective['meshtastic.mqtt_psks']}",
            ]
            if runtime_settings:
                lines.append("Runtime overrides:")
                for key, value in sorted(runtime_settings.items()):
                    shown_value = value
                    if key == "meshtastic.mqtt_psks":
                        shown_value = ", ".join(self._parse_runtime_psk_value(value))
                    lines.append(f"- {key}: {shown_value}")
            else:
                lines.append("Runtime overrides: none")
            lines.append("Use /gw gateway restart to apply changes.")
            await self._send_admin_reply(message, "\n".join(lines))
            return RouteResult(status="admin_command", detail="mqtt show")

        if len(tokens) >= 5 and tokens[2] == "set":
            field = tokens[3].strip().lower()
            value = " ".join(tokens[4:]).strip()
            setting_key = self._mqtt_setting_key(field)
            if setting_key is None:
                await self._send_admin_reply(message, f"Unknown MQTT field: {field}")
                return RouteResult(status="admin_command", detail="mqtt set unknown field")
            if not value:
                await self._send_admin_reply(message, "MQTT value cannot be empty.")
                return RouteResult(status="admin_command", detail="mqtt set empty value")

            parsed = self._normalize_mqtt_setting_value(setting_key, value)
            if parsed is None:
                await self._send_admin_reply(message, f"Invalid value for {field}.")
                return RouteResult(status="admin_command", detail="mqtt set invalid value")
            self._db.upsert_runtime_setting(setting_key, parsed, updated_by=message.sender_id)
            self._db.audit("mqtt_runtime_setting_updated", f"key={setting_key} by={message.sender_id}")
            await self._send_admin_reply(
                message,
                f"Saved {setting_key}. Use /gw gateway restart to apply.",
            )
            return RouteResult(status="admin_command", detail="mqtt set success")

        if len(tokens) >= 4 and tokens[2] == "clear":
            field = tokens[3].strip().lower()
            setting_key = self._mqtt_setting_key(field)
            if setting_key is None:
                await self._send_admin_reply(message, f"Unknown MQTT field: {field}")
                return RouteResult(status="admin_command", detail="mqtt clear unknown field")
            removed = self._db.delete_runtime_setting(setting_key)
            status = "Cleared" if removed else "No runtime override set for"
            await self._send_admin_reply(
                message,
                f"{status} {setting_key}. Use /gw gateway restart to apply.",
            )
            if removed:
                self._db.audit("mqtt_runtime_setting_cleared", f"key={setting_key} by={message.sender_id}")
            return RouteResult(status="admin_command", detail="mqtt clear")

        await self._send_admin_reply(message, "Unknown MQTT command. Use: /gw mqtt help")
        return RouteResult(status="admin_command", detail="mqtt unknown command")

    async def _handle_relay_admin_command(
        self,
        message: MessageEnvelope,
        tokens: list[str],
    ) -> RouteResult:
        if len(tokens) == 2 or (len(tokens) == 3 and tokens[2] == "help"):
            await self._send_admin_reply(
                message,
                (
                    "Relay: /gw relay show | "
                    "/gw relay set signal-prefix <on|off> | "
                    "/gw relay clear signal-prefix"
                ),
            )
            return RouteResult(status="admin_command", detail="relay help")

        if len(tokens) >= 3 and tokens[2] == "show":
            runtime_settings = self._db.list_runtime_settings(prefix="relay.")
            effective = self._effective_relay_settings(runtime_settings)
            lines = [
                "Relay settings (effective):",
                f"- signal-prefix: {effective['relay.signal_prefix_enabled']}",
            ]
            if runtime_settings:
                lines.append("Runtime overrides:")
                for key, value in sorted(runtime_settings.items()):
                    lines.append(f"- {key}: {value}")
            else:
                lines.append("Runtime overrides: none")
            await self._send_admin_reply(message, "\n".join(lines))
            return RouteResult(status="admin_command", detail="relay show")

        if len(tokens) >= 5 and tokens[2] == "set":
            field = tokens[3].strip().lower()
            value = " ".join(tokens[4:]).strip().lower()
            if field not in {"signal-prefix", "signal_prefix"}:
                await self._send_admin_reply(message, f"Unknown relay field: {field}")
                return RouteResult(status="admin_command", detail="relay set unknown field")
            normalized = self._normalize_bool_value(value)
            if normalized is None:
                await self._send_admin_reply(message, "Value must be on/off (or true/false).")
                return RouteResult(status="admin_command", detail="relay set invalid value")

            self._db.upsert_runtime_setting(
                "relay.signal_prefix_enabled",
                normalized,
                updated_by=message.sender_id,
            )
            self._meshtastic_config.prepend_signal_sender = normalized == "true"
            self._db.audit("relay_runtime_setting_updated", f"signal_prefix={normalized} by={message.sender_id}")
            await self._send_admin_reply(
                message,
                f"Relay signal-prefix set to {normalized}. Applied immediately.",
            )
            return RouteResult(status="admin_command", detail="relay set success")

        if len(tokens) >= 4 and tokens[2] == "clear":
            field = tokens[3].strip().lower()
            if field not in {"signal-prefix", "signal_prefix"}:
                await self._send_admin_reply(message, f"Unknown relay field: {field}")
                return RouteResult(status="admin_command", detail="relay clear unknown field")

            self._db.delete_runtime_setting("relay.signal_prefix_enabled")
            default_value = self._base_relay_settings["relay.signal_prefix_enabled"]
            self._meshtastic_config.prepend_signal_sender = default_value == "true"
            self._db.audit("relay_runtime_setting_cleared", f"by={message.sender_id}")
            await self._send_admin_reply(
                message,
                f"Relay signal-prefix reset to config default ({default_value}). Applied immediately.",
            )
            return RouteResult(status="admin_command", detail="relay clear success")

        await self._send_admin_reply(message, "Unknown relay command. Use: /gw relay help")
        return RouteResult(status="admin_command", detail="relay unknown command")

    def _effective_mqtt_settings(self, runtime_settings: dict[str, str]) -> dict[str, str]:
        effective = dict(self._base_mqtt_settings)
        for key, value in runtime_settings.items():
            if key not in effective:
                continue
            effective[key] = value

        effective["meshtastic.mqtt_psks"] = ", ".join(
            self._parse_runtime_psk_value(effective.get("meshtastic.mqtt_psks", ""))
        )
        return effective

    def _parse_runtime_psk_value(self, raw_value: str) -> list[str]:
        value = raw_value.strip()
        if not value:
            return []
        try:
            parsed = json.loads(value)
            if isinstance(parsed, list):
                result = [str(item).strip() for item in parsed if str(item).strip()]
                if result:
                    return result
        except json.JSONDecodeError:
            pass
        if "," in value:
            return [item.strip() for item in value.split(",") if item.strip()]
        return [value]

    def _effective_relay_settings(self, runtime_settings: dict[str, str]) -> dict[str, str]:
        effective = dict(self._base_relay_settings)
        for key, value in runtime_settings.items():
            if key in effective:
                effective[key] = value
        return effective

    def _normalize_bool_value(self, value: str) -> str | None:
        if value in {"true", "1", "yes", "on"}:
            return "true"
        if value in {"false", "0", "no", "off"}:
            return "false"
        return None

    def _mqtt_setting_key(self, field: str) -> str | None:
        return {
            "server": "meshtastic.mqtt_host",
            "host": "meshtastic.mqtt_host",
            "port": "meshtastic.mqtt_port",
            "path": "meshtastic.mqtt_root_topic",
            "root": "meshtastic.mqtt_root_topic",
            "channel": "meshtastic.mqtt_channel_global_id",
            "psk": "meshtastic.mqtt_psks",
            "psks": "meshtastic.mqtt_psks",
        }.get(field)

    def _normalize_mqtt_setting_value(self, setting_key: str, value: str) -> str | None:
        if setting_key == "meshtastic.mqtt_host":
            normalized = value.strip()
            return normalized if normalized else None
        if setting_key == "meshtastic.mqtt_port":
            if not value.isdigit():
                return None
            port = int(value)
            if port < 1 or port > 65535:
                return None
            return str(port)
        if setting_key in {"meshtastic.mqtt_root_topic", "meshtastic.mqtt_channel_global_id"}:
            normalized = value.strip()
            return normalized if normalized else None
        if setting_key == "meshtastic.mqtt_psks":
            psks = self._parse_runtime_psk_value(value)
            if not psks:
                return None
            return json.dumps(psks)
        return None

    async def _send_admin_reply(self, request_message: MessageEnvelope, text: str) -> None:
        response = MessageEnvelope(
            source=MessageSource.MESH,
            source_id="mesh-admin",
            destination_id=request_message.source_id,
            sender_id="gateway-admin",
            sender_name="gateway-admin",
            body=text,
            external_id=f"admin-reply:{request_message.external_id}:{int(datetime.now(timezone.utc).timestamp() * 1000)}",
            created_at=datetime.now(timezone.utc),
        )
        await self._signal_sink.send(response)
