from __future__ import annotations

import asyncio
import json
import logging
import ssl
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from urllib import error, parse, request

from app.core.config import ResilienceConfig, SignalConfig
from app.core.metrics import MetricsRegistry
from app.core.models import MessageEnvelope, MessageSource
from app.core.text_guard import format_relay_text, normalize_text, truncate_text

MessageHandler = Callable[[MessageEnvelope], Awaitable[None]]


def _derive_endpoint(rpc_url: str, endpoint_name: str) -> str:
    parsed = parse.urlsplit(rpc_url)
    if parsed.path.endswith("/api/v1/rpc"):
        path = parsed.path.removesuffix("/rpc") + f"/{endpoint_name}"
    else:
        root = parsed.path.rstrip("/")
        path = f"{root}/{endpoint_name}" if root else f"/{endpoint_name}"

    return parse.urlunsplit((parsed.scheme, parsed.netloc, path, parsed.query, parsed.fragment))


def _extract_group_id(data_message: dict) -> str | None:
    group_info = data_message.get("groupInfo")
    if isinstance(group_info, dict):
        group_id = group_info.get("groupId") or group_info.get("groupIdBase64")
        if isinstance(group_id, str) and group_id:
            return group_id

    group_v2 = data_message.get("groupV2")
    if isinstance(group_v2, dict):
        group_id = group_v2.get("id")
        if isinstance(group_id, str) and group_id:
            return group_id

    group_context = data_message.get("groupContext")
    if isinstance(group_context, dict):
        group_id = group_context.get("id")
        if isinstance(group_id, str) and group_id:
            return group_id

    return None


def _extract_envelope(event_payload: dict) -> dict | None:
    envelope = event_payload.get("envelope")
    if isinstance(envelope, dict):
        return envelope

    result = event_payload.get("result")
    if isinstance(result, dict):
        nested = result.get("envelope")
        if isinstance(nested, dict):
            return nested

    params = event_payload.get("params")
    if not isinstance(params, dict):
        return None

    envelope = params.get("envelope")
    if isinstance(envelope, dict):
        return envelope

    result = params.get("result")
    if isinstance(result, dict):
        nested = result.get("envelope")
        if isinstance(nested, dict):
            return nested

    return None


def _extract_data_message(envelope: dict) -> tuple[dict | None, bool]:
    data_message = envelope.get("dataMessage")
    if isinstance(data_message, dict):
        return data_message, False

    content = envelope.get("content")
    if isinstance(content, dict):
        nested_data_message = content.get("dataMessage")
        if isinstance(nested_data_message, dict):
            return nested_data_message, False
        sync_message = content.get("syncMessage")
        if isinstance(sync_message, dict):
            sent_message = sync_message.get("sentMessage")
            if not isinstance(sent_message, dict):
                sent_message = sync_message.get("sent")
            if isinstance(sent_message, dict):
                return sent_message, True

    sync_message = envelope.get("syncMessage")
    if not isinstance(sync_message, dict):
        return None, False

    sent_message = sync_message.get("sentMessage")
    if not isinstance(sent_message, dict):
        sent_message = sync_message.get("sent")
    if isinstance(sent_message, dict):
        return sent_message, True

    return None, False


def _normalize_signal_event(
    event_payload: dict,
    *,
    target_group_id: str,
    mesh_channel_id: int,
    own_account_number: str = "",
) -> MessageEnvelope | None:
    method = event_payload.get("method")
    if method is not None and method != "receive":
        return None

    envelope = _extract_envelope(event_payload)
    if not envelope:
        return None

    data_message, is_sync_sent = _extract_data_message(envelope)
    if data_message is None:
        return None

    body = data_message.get("message")
    if not isinstance(body, str) or not body.strip():
        return None

    group_id = _extract_group_id(data_message)
    if group_id != target_group_id:
        return None

    source_number = envelope.get("sourceNumber")
    source_uuid = envelope.get("sourceUuid")
    sender_id = source_number or source_uuid
    if not isinstance(sender_id, str) or not sender_id:
        return None

    sender_name = envelope.get("sourceName")
    if sender_name is not None and not isinstance(sender_name, str):
        sender_name = None

    if (
        is_sync_sent
        and own_account_number
        and sender_id == own_account_number
        and body.lstrip().startswith("[mesh]")
    ):
        # Avoid relaying gateway-generated mesh->signal messages back into mesh.
        return None

    timestamp_raw = data_message.get("timestamp", envelope.get("timestamp"))
    timestamp_ms = int(timestamp_raw) if isinstance(timestamp_raw, int | float) else None
    if isinstance(timestamp_raw, str) and timestamp_raw.isdigit():
        timestamp_ms = int(timestamp_raw)

    server_guid = envelope.get("serverGuid")
    external_anchor = server_guid if isinstance(server_guid, str) and server_guid else timestamp_ms
    if external_anchor is None:
        external_anchor = body[:32]

    created_at = datetime.now(timezone.utc)
    if isinstance(timestamp_ms, int):
        created_at = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)

    return MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id=group_id,
        destination_id=f"mesh-channel-{mesh_channel_id}",
        sender_id=sender_id,
        sender_name=sender_name,
        body=body.strip(),
        external_id=f"signal:{sender_id}:{external_anchor}",
        created_at=created_at,
    )


class SignalClient:
    def __init__(
        self,
        config: SignalConfig,
        *,
        mesh_channel_id: int,
        resilience: ResilienceConfig | None = None,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self._config = config
        self._mesh_channel_id = mesh_channel_id
        self._resilience = resilience or ResilienceConfig()
        self._metrics = metrics
        self._logger = logging.getLogger("gateway.signal")
        self._running = False
        self._handler: MessageHandler | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._startup_started_at = datetime.now(timezone.utc)

        self._rpc_url = config.rpc_url
        self._events_url = _derive_endpoint(config.rpc_url, "events")
        self._check_url = _derive_endpoint(config.rpc_url, "check")
        self._auth_header = (
            {"Authorization": f"Bearer {config.auth_token}"} if config.auth_token else {}
        )
        self._ssl_context = self._build_ssl_context()
        if self._metrics:
            self._metrics.set_gauge("gateway_adapter_up", 0.0, labels={"adapter": "signal"})

    def register_handler(self, handler: MessageHandler) -> None:
        self._handler = handler

    async def connect(self) -> None:
        self._startup_started_at = datetime.now(timezone.utc)
        await asyncio.to_thread(self._check_daemon_health)
        await asyncio.to_thread(self._ensure_receive_subscription)
        if self._metrics:
            self._metrics.set_gauge("gateway_adapter_up", 1.0, labels={"adapter": "signal"})
        self._logger.info(
            "Signal adapter initialized rpc_url=%s events_url=%s", self._rpc_url, self._events_url
        )

    async def run(self) -> None:
        self._running = True
        self._loop = asyncio.get_running_loop()
        backoff_seconds = self._resilience.initial_backoff_seconds
        self._logger.info("Signal adapter event loop started")

        while self._running:
            try:
                await asyncio.to_thread(self._consume_sse_stream)
                backoff_seconds = self._resilience.initial_backoff_seconds
                await asyncio.sleep(0.2)
            except Exception:
                if self._metrics:
                    self._metrics.inc("gateway_adapter_errors_total", labels={"adapter": "signal"})
                self._logger.exception(
                    "Signal SSE consumer failed; retrying in %.1fs",
                    backoff_seconds,
                )
                await asyncio.sleep(backoff_seconds)
                backoff_seconds = min(
                    self._resilience.max_backoff_seconds,
                    max(backoff_seconds * 2, self._resilience.initial_backoff_seconds),
                )

    async def send(self, message: MessageEnvelope) -> None:
        relay_text = format_relay_text(
            source_tag=message.source.value,
            sender=message.sender_name or message.sender_id,
            body=message.body,
            max_chars=self._resilience.max_signal_message_chars,
        )
        payload = {
            "jsonrpc": "2.0",
            "id": message.external_id,
            "method": "send",
            "params": {
                "groupId": self._config.group_id,
                "message": relay_text,
            },
        }
        self._logger.info("Forwarding message to Signal group %s", self._config.group_id)
        await self._post_rpc_with_retry(payload, operation_name="send")
        if self._metrics:
            self._metrics.inc("gateway_adapter_sent_total", labels={"adapter": "signal"})

    async def list_group_members(self) -> list[dict]:
        payload = {
            "jsonrpc": "2.0",
            "id": "list-groups",
            "method": "listGroups",
        }
        response = await self._post_rpc_with_retry(payload, operation_name="listGroups")
        if not isinstance(response, dict):
            return []

        groups = response.get("result")
        if not isinstance(groups, list):
            return []

        target_group = None
        for group in groups:
            if isinstance(group, dict) and group.get("id") == self._config.group_id:
                target_group = group
                break
        if not isinstance(target_group, dict):
            return []

        members = target_group.get("members")
        if not isinstance(members, list):
            return []

        normalized: list[dict] = []
        for member in members:
            if not isinstance(member, dict):
                continue
            uuid = member.get("uuid")
            number = member.get("number")
            if not isinstance(uuid, str) or not uuid:
                continue
            normalized.append(
                {
                    "uuid": uuid,
                    "number": number if isinstance(number, str) and number else None,
                }
            )
        return normalized

    async def stop(self) -> None:
        self._running = False
        if self._metrics:
            self._metrics.set_gauge("gateway_adapter_up", 0.0, labels={"adapter": "signal"})

    def _build_ssl_context(self) -> ssl.SSLContext | None:
        scheme = parse.urlsplit(self._rpc_url).scheme.lower()
        if scheme != "https":
            return None

        if not self._config.verify_tls:
            return ssl._create_unverified_context()

        if self._config.ca_bundle_path:
            return ssl.create_default_context(cafile=self._config.ca_bundle_path)

        return ssl.create_default_context()

    def _open_request(self, req: request.Request, *, timeout: int):
        return request.urlopen(req, timeout=timeout, context=self._ssl_context)

    def _check_daemon_health(self) -> None:
        req = request.Request(self._check_url, headers=self._auth_header, method="GET")
        with self._open_request(req, timeout=self._config.connect_timeout_seconds) as response:
            response.read()

    def _ensure_receive_subscription(self) -> None:
        try:
            self._post_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": "subscribe-receive",
                    "method": "subscribeReceive",
                }
            )
        except error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            # If daemon is running in auto receive mode, subscribe isn't required.
            if "Receive mode is not manual" in body:
                self._logger.info("Signal daemon receive mode is auto; subscribeReceive skipped")
                return
            raise

    def _consume_sse_stream(self) -> None:
        req = request.Request(self._events_url, headers=self._auth_header, method="GET")
        with self._open_request(req, timeout=self._config.stream_timeout_seconds) as response:
            event_lines: list[str] = []
            for raw_line in response:
                if not self._running:
                    return

                line = raw_line.decode("utf-8", errors="replace").strip()
                if not line:
                    self._process_sse_event(event_lines)
                    event_lines.clear()
                    continue

                if line.startswith("data:"):
                    event_lines.append(line[5:].strip())
                    continue

                if line.startswith("{") or line.startswith("["):
                    # Some signal-cli daemon builds emit newline-delimited JSON rather than SSE data frames.
                    if event_lines:
                        event_lines.append(line)
                    else:
                        self._process_sse_event([line])
                    continue

            # Drain trailing event if stream closes without a blank line.
            if event_lines:
                self._process_sse_event(event_lines)

    def _process_sse_event(self, event_lines: list[str]) -> None:
        if not event_lines:
            return

        raw_payload = "\n".join(event_lines)
        if len(raw_payload) > self._resilience.max_inbound_event_chars:
            self._logger.warning(
                "Skipping oversized Signal SSE payload (%s chars > %s)",
                len(raw_payload),
                self._resilience.max_inbound_event_chars,
            )
            if self._metrics:
                self._metrics.inc(
                    "gateway_adapter_dropped_total",
                    labels={"adapter": "signal", "reason": "oversized_event"},
                )
            return
        if not self._handler or self._loop is None:
            return

        try:
            payload = json.loads(raw_payload)
        except json.JSONDecodeError:
            self._logger.debug("Skipping malformed SSE payload: %s", raw_payload)
            if self._metrics:
                self._metrics.inc(
                    "gateway_adapter_dropped_total",
                    labels={"adapter": "signal", "reason": "malformed_json"},
                )
            return

        message = _normalize_signal_event(
            payload,
            target_group_id=self._config.group_id,
            mesh_channel_id=self._mesh_channel_id,
            own_account_number=self._config.account_number,
        )
        if not message:
            if self._metrics:
                self._metrics.inc(
                    "gateway_adapter_dropped_total",
                    labels={"adapter": "signal", "reason": "ignored_event"},
                )
            return
        if self._is_startup_replay(message):
            self._logger.debug(
                "Ignoring potential replay message external_id=%s created_at=%s",
                message.external_id,
                message.created_at.isoformat(),
            )
            if self._metrics:
                self._metrics.inc(
                    "gateway_adapter_dropped_total",
                    labels={"adapter": "signal", "reason": "startup_replay"},
                )
            return

        message.body = normalize_text(message.body)
        message.body = truncate_text(message.body, self._resilience.max_inbound_message_chars)
        if not message.body:
            if self._metrics:
                self._metrics.inc(
                    "gateway_adapter_dropped_total",
                    labels={"adapter": "signal", "reason": "empty_message"},
                )
            return
        if self._metrics:
            self._metrics.inc("gateway_adapter_received_total", labels={"adapter": "signal"})

        future = asyncio.run_coroutine_threadsafe(self._handler(message), self._loop)
        try:
            future.result(timeout=15)
        except Exception:
            self._logger.exception("Signal message handler failed external_id=%s", message.external_id)
            if self._metrics:
                self._metrics.inc("gateway_adapter_errors_total", labels={"adapter": "signal"})

    def _is_startup_replay(self, message: MessageEnvelope) -> bool:
        created_at = message.created_at
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)
        cutoff = self._startup_started_at - timedelta(
            seconds=self._resilience.startup_replay_grace_seconds
        )
        return created_at < cutoff

    async def _post_rpc_with_retry(self, payload: dict, *, operation_name: str) -> dict | None:
        attempt = 1
        backoff_seconds = self._resilience.initial_backoff_seconds

        while True:
            try:
                return await asyncio.to_thread(self._post_rpc, payload)
            except Exception:
                if attempt >= self._resilience.max_send_attempts:
                    raise

                if self._metrics:
                    self._metrics.inc(
                        "gateway_adapter_retries_total",
                        labels={"adapter": "signal", "operation": operation_name},
                    )
                self._logger.warning(
                    "Signal RPC %s failed on attempt %s/%s; retrying in %.1fs",
                    operation_name,
                    attempt,
                    self._resilience.max_send_attempts,
                    backoff_seconds,
                )
                await asyncio.sleep(backoff_seconds)
                backoff_seconds = min(
                    self._resilience.max_backoff_seconds,
                    max(backoff_seconds * 2, self._resilience.initial_backoff_seconds),
                )
                attempt += 1

    def _post_rpc(self, payload: dict) -> dict | None:
        body = json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        headers.update(self._auth_header)
        req = request.Request(
            self._rpc_url,
            data=body,
            headers=headers,
            method="POST",
        )
        with self._open_request(req, timeout=self._config.connect_timeout_seconds) as response:
            raw = response.read().decode("utf-8", errors="replace").strip()
            return json.loads(raw) if raw else None
