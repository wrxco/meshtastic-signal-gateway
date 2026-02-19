from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import logging
import re
import threading
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone

from app.core.config import MeshtasticConfig, ResilienceConfig
from app.core.metrics import MetricsRegistry
from app.core.models import MessageEnvelope, MessageSource
from app.core.text_guard import format_relay_text, normalize_text, truncate_text

MessageHandler = Callable[[MessageEnvelope], Awaitable[None]]
_BROADCAST_NODE_NUM = 0xFFFFFFFF
_DEFAULT_CHANNEL_PSK = bytes.fromhex("d4f1bb3a20290759f0bcffabcf4e6901")
_NO_ENCRYPTION_PSK = bytes(16)


def _extract_mesh_text(packet: dict) -> str | None:
    decoded = packet.get("decoded")
    if not isinstance(decoded, dict):
        return None

    text = decoded.get("text")
    if isinstance(text, str) and text.strip():
        return text.strip()

    data = decoded.get("data")
    if isinstance(data, dict):
        nested_text = data.get("text")
        if isinstance(nested_text, str) and nested_text.strip():
            return nested_text.strip()

    payload = decoded.get("payload")
    if isinstance(payload, (bytes, bytearray)):
        try:
            value = bytes(payload).decode("utf-8").strip()
        except UnicodeDecodeError:
            return None
        return value or None

    if isinstance(payload, str) and payload.strip():
        return payload.strip()

    return None


def _parse_rx_time(packet: dict) -> datetime:
    rx_time = packet.get("rxTime")
    if isinstance(rx_time, str) and rx_time.isdigit():
        rx_time = int(rx_time)

    if isinstance(rx_time, int | float):
        timestamp = float(rx_time)
        # Support both epoch seconds and epoch milliseconds.
        if timestamp > 1_000_000_000_000:
            timestamp = timestamp / 1000
        return datetime.fromtimestamp(timestamp, tz=timezone.utc)

    return datetime.now(timezone.utc)


def _normalize_mesh_packet(packet: dict, *, target_channel_id: int) -> MessageEnvelope | None:
    channel_raw = packet.get("channel", 0)
    if isinstance(channel_raw, str) and channel_raw.isdigit():
        channel = int(channel_raw)
    elif isinstance(channel_raw, int):
        channel = channel_raw
    else:
        return None

    if channel != target_channel_id:
        return None

    body = _extract_mesh_text(packet)
    if not body:
        return None

    sender_id: str | None = None
    from_id = packet.get("fromId")
    if isinstance(from_id, str) and from_id:
        sender_id = from_id

    from_num = packet.get("from")
    if not sender_id and isinstance(from_num, int | str):
        sender_id = str(from_num)

    if not sender_id:
        return None

    sender_name = packet.get("fromLongName")
    if sender_name is not None and not isinstance(sender_name, str):
        sender_name = None

    packet_id = packet.get("id")
    if isinstance(packet_id, str) and packet_id:
        external_anchor = packet_id
    elif isinstance(packet_id, int):
        external_anchor = str(packet_id)
    else:
        external_anchor = str(packet.get("rxTime", body[:24]))

    return MessageEnvelope(
        source=MessageSource.MESH,
        source_id=f"mesh-channel-{channel}",
        destination_id="signal-group",
        sender_id=sender_id,
        sender_name=sender_name,
        body=body,
        external_id=f"mesh:{sender_id}:{external_anchor}",
        created_at=_parse_rx_time(packet),
    )


def _node_num_to_mesh_id(node_num: int) -> str:
    return f"!{node_num & 0xFFFFFFFF:08x}"


def _mesh_id_or_hash_to_node_num(value: str) -> int:
    stripped = value.strip()
    if stripped.startswith("!") and len(stripped) == 9:
        try:
            node_num = int(stripped[1:], 16)
            if node_num not in {0, _BROADCAST_NODE_NUM}:
                return node_num
        except ValueError:
            pass

    digest = hashlib.blake2b(stripped.encode("utf-8"), digest_size=4).digest()
    node_num = int.from_bytes(digest, byteorder="big", signed=False)
    if node_num in {0, _BROADCAST_NODE_NUM}:
        node_num = 0x7F000001
    return node_num


def _mqtt_topic_prefix(root_topic: str) -> str:
    return f"{root_topic.strip().rstrip('/')}/2/e"


def _normalize_psk_bytes(raw_key: bytes) -> bytes:
    if len(raw_key) == 16:
        return raw_key
    if len(raw_key) == 1:
        if raw_key[0] == 0:
            return _NO_ENCRYPTION_PSK
        return _DEFAULT_CHANNEL_PSK[:-1] + raw_key
    raise ValueError("Meshtastic PSK must be 16 bytes or a 1-byte short code")


def _decode_psk_value(raw_value: str) -> bytes:
    value = raw_value.strip()
    if not value:
        raise ValueError("Meshtastic MQTT PSK value cannot be empty")

    lower_value = value.lower()
    if lower_value in {"default", "public"}:
        return _DEFAULT_CHANNEL_PSK
    if lower_value == "none":
        return _NO_ENCRYPTION_PSK
    if lower_value.startswith("simple") and lower_value[6:].isdigit():
        simple_index = int(lower_value[6:]) + 1
        if simple_index < 1 or simple_index > 255:
            raise ValueError(f"Invalid simple PSK value: {value}")
        return _DEFAULT_CHANNEL_PSK[:-1] + bytes([simple_index])

    candidate = value
    if lower_value.startswith("0x"):
        candidate = value[2:]
    compact_hex = candidate.replace(":", "").replace("-", "").replace(" ", "")
    if compact_hex and re.fullmatch(r"[0-9a-fA-F]+", compact_hex):
        try:
            return _normalize_psk_bytes(bytes.fromhex(compact_hex))
        except ValueError as exc:
            raise ValueError(f"Invalid hex Meshtastic PSK: {value}") from exc

    base64_value = value[7:] if lower_value.startswith("base64:") else value
    normalized_base64 = base64_value.replace("-", "+").replace("_", "/")
    normalized_base64 += "=" * ((4 - len(normalized_base64) % 4) % 4)
    try:
        decoded = base64.b64decode(normalized_base64, validate=True)
    except binascii.Error as exc:
        raise ValueError(f"Invalid Meshtastic PSK encoding: {value}") from exc
    return _normalize_psk_bytes(decoded)


def _resolve_mqtt_psks(raw_values: list[str] | tuple[str, ...] | None) -> tuple[bytes, ...]:
    if not raw_values:
        return (_DEFAULT_CHANNEL_PSK,)

    keys: list[bytes] = []
    seen = set()
    for raw_value in raw_values:
        key = _decode_psk_value(str(raw_value))
        if key in seen:
            continue
        seen.add(key)
        keys.append(key)

    if not keys:
        return (_DEFAULT_CHANNEL_PSK,)
    return tuple(keys)


def _meshtastic_ctr_nonce(*, packet_id: int, sender_node_num: int) -> bytes:
    nonce = bytearray(16)
    nonce[0:8] = (packet_id & 0xFFFFFFFFFFFFFFFF).to_bytes(8, byteorder="little")
    nonce[8:12] = (sender_node_num & 0xFFFFFFFF).to_bytes(4, byteorder="little")
    return bytes(nonce)


def _aes_ctr_crypt(data: bytes, *, key: bytes, nonce: bytes) -> bytes:
    try:
        from Crypto.Cipher import AES
    except ImportError as exc:
        raise RuntimeError(
            "pycryptodome is required for Meshtastic MQTT encrypted payload support"
        ) from exc

    cipher = AES.new(
        key,
        AES.MODE_CTR,
        nonce=nonce[:12],
        initial_value=int.from_bytes(nonce[12:], byteorder="big"),
    )
    return cipher.encrypt(data)


def _decrypt_mqtt_packet_text(
    packet,
    *,
    psk_candidates: tuple[bytes, ...],
) -> tuple[bytes | None, str]:
    try:
        from google.protobuf.message import DecodeError
        from meshtastic.protobuf import mesh_pb2, portnums_pb2
    except ImportError as exc:
        raise RuntimeError(
            "meshtastic protobufs are required for mqtt transport; install dependencies before starting gateway"
        ) from exc

    encrypted_payload = bytes(packet.encrypted)
    if not encrypted_payload:
        return None, "encrypted_or_unsupported"
    if bool(getattr(packet, "pki_encrypted", False)):
        return None, "encrypted_or_unsupported"

    sender_node_num = int(getattr(packet, "from", 0))
    packet_id = int(packet.id)
    if sender_node_num <= 0 or packet_id <= 0:
        return None, "encrypted_or_unsupported"

    nonce = _meshtastic_ctr_nonce(packet_id=packet_id, sender_node_num=sender_node_num)
    saw_non_text = False
    for psk in psk_candidates:
        try:
            decrypted = _aes_ctr_crypt(encrypted_payload, key=psk, nonce=nonce)
        except Exception:
            continue

        data_message = mesh_pb2.Data()
        try:
            data_message.ParseFromString(decrypted)
        except DecodeError:
            continue

        if data_message.portnum == portnums_pb2.TEXT_MESSAGE_APP:
            payload_bytes = bytes(data_message.payload)
            if payload_bytes:
                return payload_bytes, "ok"
            return None, "empty_message"

        if data_message.portnum != portnums_pb2.UNKNOWN_APP:
            saw_non_text = True

    if saw_non_text:
        return None, "non_text_port"
    return None, "decrypt_failed"


def _channel_hash(value: bytes) -> int:
    result = 0
    for item in value:
        result ^= item
    return result


def _compute_channel_hash(channel_name: str, psk: bytes) -> int:
    return _channel_hash(channel_name.encode("utf-8")) ^ _channel_hash(psk)


def _split_mesh_text_chunks(
    body: str,
    *,
    max_chars: int,
    prefix: str = "",
) -> list[str]:
    normalized_body = body.strip()
    if not normalized_body:
        return []

    if len(prefix) + len(normalized_body) <= max_chars:
        return [f"{prefix}{normalized_body}"]

    # If prefix is too large to leave room for chunk content (+ optional suffix), fallback to truncation.
    if len(prefix) >= max_chars - 8:
        return [truncate_text(f"{prefix}{normalized_body}", max_chars)]

    expected_parts = 1
    while True:
        segments: list[str] = []
        cursor = 0
        while cursor < len(normalized_body):
            suffix = f" ({len(segments) + 1}/{expected_parts})" if expected_parts > 1 else ""
            available = max_chars - len(prefix) - len(suffix)
            if available <= 0:
                return [truncate_text(f"{prefix}{normalized_body}", max_chars)]

            segment = normalized_body[cursor : cursor + available]
            segments.append(segment)
            cursor += len(segment)

        if len(segments) == expected_parts:
            if expected_parts == 1:
                return [f"{prefix}{segments[0]}"]
            return [
                f"{prefix}{segment} ({index}/{expected_parts})"
                for index, segment in enumerate(segments, start=1)
            ]
        expected_parts = len(segments)


def _extract_mqtt_text_message(
    payload: bytes,
    *,
    target_channel_global_id: str,
    psk_candidates: tuple[bytes, ...] = (_DEFAULT_CHANNEL_PSK,),
) -> tuple[MessageEnvelope | None, str]:
    try:
        from google.protobuf.message import DecodeError
        from meshtastic.protobuf import mqtt_pb2, portnums_pb2
    except ImportError as exc:
        raise RuntimeError(
            "meshtastic protobufs are required for mqtt transport; install dependencies before starting gateway"
        ) from exc

    envelope = mqtt_pb2.ServiceEnvelope()
    try:
        envelope.ParseFromString(payload)
    except DecodeError:
        return None, "invalid_envelope"

    if envelope.channel_id != target_channel_global_id:
        return None, "channel_mismatch"
    if not envelope.HasField("packet"):
        return None, "missing_packet"

    packet = envelope.packet
    body_bytes: bytes
    if packet.HasField("decoded"):
        if packet.decoded.portnum != portnums_pb2.TEXT_MESSAGE_APP:
            return None, "non_text_port"
        body_bytes = bytes(packet.decoded.payload)
    elif packet.encrypted:
        body_bytes, reason = _decrypt_mqtt_packet_text(
            packet,
            psk_candidates=psk_candidates,
        )
        if body_bytes is None:
            return None, reason
    else:
        return None, "encrypted_or_unsupported"

    if not body_bytes:
        return None, "empty_message"

    try:
        body = body_bytes.decode("utf-8").strip()
    except UnicodeDecodeError:
        return None, "invalid_utf8"
    if not body:
        return None, "empty_message"

    sender_num = int(getattr(packet, "from", 0))
    sender_id = _node_num_to_mesh_id(sender_num) if sender_num else envelope.gateway_id or "mqtt-node"

    packet_id = int(packet.id)
    external_anchor = str(packet_id) if packet_id else str(int(datetime.now(timezone.utc).timestamp()))
    created_at = datetime.now(timezone.utc)
    if int(packet.rx_time) > 0:
        created_at = datetime.fromtimestamp(int(packet.rx_time), tz=timezone.utc)

    message = MessageEnvelope(
        source=MessageSource.MESH,
        source_id=f"mesh-mqtt-{envelope.channel_id}",
        destination_id="signal-group",
        sender_id=sender_id,
        sender_name=None,
        body=body,
        external_id=f"mesh-mqtt:{sender_id}:{external_anchor}",
        created_at=created_at,
    )
    return message, "ok"


def _build_mqtt_service_envelope(
    text: str,
    *,
    channel_global_id: str,
    gateway_id: str,
    sender_node_num: int,
    packet_id: int,
    hop_limit: int,
    outbound_psk: bytes,
) -> bytes:
    try:
        from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2
    except ImportError as exc:
        raise RuntimeError(
            "meshtastic protobufs are required for mqtt transport; install dependencies before starting gateway"
        ) from exc

    packet = mesh_pb2.MeshPacket()
    setattr(packet, "from", sender_node_num)
    packet.to = _BROADCAST_NODE_NUM
    packet.channel = _compute_channel_hash(channel_global_id, outbound_psk)
    packet.id = packet_id
    packet.rx_time = int(datetime.now(timezone.utc).timestamp())
    packet.hop_limit = max(1, min(7, hop_limit))
    packet.want_ack = False
    packet.via_mqtt = True
    packet.transport_mechanism = mesh_pb2.MeshPacket.TRANSPORT_MQTT

    data_message = mesh_pb2.Data()
    data_message.portnum = portnums_pb2.TEXT_MESSAGE_APP
    data_message.payload = text.encode("utf-8")
    if outbound_psk == _NO_ENCRYPTION_PSK:
        packet.decoded.portnum = data_message.portnum
        packet.decoded.payload = data_message.payload
    else:
        packet.encrypted = _aes_ctr_crypt(
            data_message.SerializeToString(),
            key=outbound_psk,
            nonce=_meshtastic_ctr_nonce(packet_id=packet_id, sender_node_num=sender_node_num),
        )

    envelope = mqtt_pb2.ServiceEnvelope(
        packet=packet,
        channel_id=channel_global_id,
        gateway_id=gateway_id,
    )
    return envelope.SerializeToString()


class MeshtasticClient:
    def __init__(
        self,
        config: MeshtasticConfig,
        *,
        resilience: ResilienceConfig | None = None,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self._config = config
        self._resilience = resilience or ResilienceConfig()
        self._metrics = metrics
        self._logger = logging.getLogger("gateway.meshtastic")
        self._running = False
        self._handler: MessageHandler | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._startup_started_at = datetime.now(timezone.utc)
        self._transport = self._config.transport.strip().lower()

        self._interface = None
        self._pub = None
        self._subscribed = False
        self._mqtt_client = None
        self._mqtt_connect_event = threading.Event()
        self._mqtt_connect_error: str | None = None
        self._mqtt_subscribe_topic = ""
        self._mqtt_publish_topic = ""
        self._mqtt_psk_candidates = _resolve_mqtt_psks(self._config.mqtt_psks)
        self._mqtt_outbound_psk = self._mqtt_psk_candidates[0]
        self._mqtt_sender_node_num = _mesh_id_or_hash_to_node_num(self._config.mqtt_gateway_id)
        self._mqtt_packet_id = int(datetime.now(timezone.utc).timestamp()) & 0xFFFFFFFF
        if self._metrics:
            self._metrics.set_gauge("gateway_adapter_up", 0.0, labels={"adapter": "meshtastic"})

    def register_handler(self, handler: MessageHandler) -> None:
        self._handler = handler

    async def connect(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._startup_started_at = datetime.now(timezone.utc)

        if self._transport == "mqtt":
            self._mqtt_subscribe_topic = (
                f"{_mqtt_topic_prefix(self._config.mqtt_root_topic)}/"
                f"{self._config.mqtt_channel_global_id}/+"
            )
            self._mqtt_publish_topic = (
                f"{_mqtt_topic_prefix(self._config.mqtt_root_topic)}/"
                f"{self._config.mqtt_channel_global_id}/{self._config.mqtt_gateway_id}"
            )
            await asyncio.to_thread(self._connect_mqtt)
        else:
            self._interface = await asyncio.to_thread(self._build_interface)
            self._subscribe_receive_events()

        if self._metrics:
            self._metrics.set_gauge("gateway_adapter_up", 1.0, labels={"adapter": "meshtastic"})

        self._logger.info(
            "Meshtastic adapter initialized transport=%s tcp_host=%s tcp_port=%s mqtt_host=%s mqtt_port=%s mqtt_outbound_encrypted=%s",
            self._transport,
            self._config.host,
            self._config.port,
            self._config.mqtt_host,
            self._config.mqtt_port,
            self._mqtt_outbound_psk != _NO_ENCRYPTION_PSK,
        )

    async def run(self) -> None:
        self._running = True
        self._logger.info("Meshtastic adapter event loop started")
        while self._running:
            await asyncio.sleep(1)

    async def send(self, message: MessageEnvelope) -> None:
        if self._transport == "mqtt":
            if self._mqtt_client is None:
                raise RuntimeError("Meshtastic MQTT client not connected")
        elif self._interface is None:
            raise RuntimeError("Meshtastic interface not connected")

        outbound_text_chunks = self._build_outbound_chunks(message)
        if not outbound_text_chunks:
            raise ValueError("outbound meshtastic text is empty after formatting")
        self._logger.info(
            "Forwarding message to Meshtastic transport=%s from=%s chunks=%s",
            self._transport,
            message.sender_id,
            len(outbound_text_chunks),
        )
        for text in outbound_text_chunks:
            await self._send_with_retry(text)
            if self._metrics:
                self._metrics.inc("gateway_adapter_sent_total", labels={"adapter": "meshtastic"})
        if self._metrics:
            self._metrics.inc(
                "gateway_adapter_chunks_sent_total",
                value=float(len(outbound_text_chunks)),
                labels={"adapter": "meshtastic"},
            )

    async def stop(self) -> None:
        self._running = False
        if self._metrics:
            self._metrics.set_gauge("gateway_adapter_up", 0.0, labels={"adapter": "meshtastic"})

        if self._subscribed and self._pub is not None:
            self._pub.unsubscribe(self._on_receive, "meshtastic.receive")
            self._subscribed = False

        if self._interface is not None:
            await asyncio.to_thread(self._interface.close)
            self._interface = None

        if self._mqtt_client is not None:
            await asyncio.to_thread(self._disconnect_mqtt)

    def _build_interface(self):
        try:
            from meshtastic import serial_interface, tcp_interface
        except ImportError as exc:
            raise RuntimeError(
                "meshtastic package is required; install dependencies before starting gateway"
            ) from exc

        if self._transport == "tcp":
            return tcp_interface.TCPInterface(
                hostname=self._config.host,
                portNumber=self._config.port,
            )

        if self._transport == "serial":
            if not self._config.serial_port:
                raise ValueError("meshtastic.serial_port is required for serial transport")

            return serial_interface.SerialInterface(
                devPath=self._config.serial_port,
                baudrate=self._config.baudrate,
            )

        raise ValueError("meshtastic.transport must be one of: tcp, serial, mqtt")

    def _subscribe_receive_events(self) -> None:
        try:
            from pubsub import pub
        except ImportError as exc:
            raise RuntimeError(
                "pypubsub is required for meshtastic receive subscription"
            ) from exc

        self._pub = pub
        pub.subscribe(self._on_receive, "meshtastic.receive")
        self._subscribed = True

    def _connect_mqtt(self) -> None:
        try:
            import paho.mqtt.client as mqtt
        except ImportError as exc:
            raise RuntimeError(
                "paho-mqtt is required for meshtastic mqtt transport; install dependencies before starting gateway"
            ) from exc

        try:
            client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        except Exception:
            client = mqtt.Client()
        client.on_connect = self._on_mqtt_connect
        client.on_disconnect = self._on_mqtt_disconnect
        client.on_message = self._on_mqtt_message

        if self._config.mqtt_username:
            client.username_pw_set(self._config.mqtt_username, self._config.mqtt_password or None)
        if self._config.mqtt_use_tls:
            client.tls_set()
            client.tls_insecure_set(self._config.mqtt_insecure_tls)

        self._mqtt_connect_event.clear()
        self._mqtt_connect_error = None
        client.connect(self._config.mqtt_host, self._config.mqtt_port, self._config.mqtt_keepalive_seconds)
        client.loop_start()

        if not self._mqtt_connect_event.wait(timeout=15):
            client.loop_stop()
            client.disconnect()
            raise RuntimeError("Meshtastic MQTT connect timed out")
        if self._mqtt_connect_error:
            client.loop_stop()
            client.disconnect()
            raise RuntimeError(self._mqtt_connect_error)

        self._mqtt_client = client

    def _disconnect_mqtt(self) -> None:
        if self._mqtt_client is None:
            return
        self._mqtt_client.loop_stop()
        self._mqtt_client.disconnect()
        self._mqtt_client = None
        self._mqtt_connect_event.clear()
        self._mqtt_connect_error = None

    def _on_mqtt_connect(self, client, userdata, flags, reason_code, properties=None) -> None:
        rc = int(getattr(reason_code, "value", reason_code))
        if rc != 0:
            self._mqtt_connect_error = f"Meshtastic MQTT connect failed rc={rc}"
            self._mqtt_connect_event.set()
            return

        result, _mid = client.subscribe(self._mqtt_subscribe_topic, qos=self._config.mqtt_qos)
        try:
            import paho.mqtt.client as mqtt

            if result != mqtt.MQTT_ERR_SUCCESS:
                self._mqtt_connect_error = f"Meshtastic MQTT subscribe failed result={result}"
        except ImportError:
            if result != 0:
                self._mqtt_connect_error = f"Meshtastic MQTT subscribe failed result={result}"
        self._mqtt_connect_event.set()

    def _on_mqtt_disconnect(self, client, userdata, *args) -> None:
        reason_code = 0
        if len(args) >= 2:
            reason_code = int(getattr(args[1], "value", args[1]))
        elif len(args) == 1:
            reason_code = int(getattr(args[0], "value", args[0]))

        if reason_code:
            self._logger.warning("Meshtastic MQTT disconnected reason=%s", reason_code)

    def _on_mqtt_message(self, client, userdata, message) -> None:
        if not self._running:
            return
        payload = getattr(message, "payload", b"")
        if not isinstance(payload, (bytes, bytearray)):
            self._drop_message("invalid_payload")
            return
        if len(payload) > self._resilience.max_inbound_event_chars:
            self._drop_message("oversized_event")
            return

        parsed, reason = _extract_mqtt_text_message(
            bytes(payload),
            target_channel_global_id=self._config.mqtt_channel_global_id,
            psk_candidates=self._mqtt_psk_candidates,
        )
        if parsed is None:
            self._drop_message(reason)
            return
        self._schedule_inbound_message(parsed)

    def _on_receive(self, packet=None, interface=None, **kwargs) -> None:
        if not isinstance(packet, dict):
            return

        message = _normalize_mesh_packet(packet, target_channel_id=self._config.channel_id)
        if message is None:
            self._drop_message("ignored_packet")
            return
        self._schedule_inbound_message(message)

    def _schedule_inbound_message(self, message: MessageEnvelope) -> None:
        if not self._running or self._handler is None or self._loop is None:
            return
        if self._is_startup_replay(message):
            self._logger.debug(
                "Ignoring potential replay packet external_id=%s created_at=%s",
                message.external_id,
                message.created_at.isoformat(),
            )
            self._drop_message("startup_replay")
            return

        message.body = normalize_text(message.body)
        message.body = truncate_text(message.body, self._resilience.max_inbound_message_chars)
        if not message.body:
            self._drop_message("empty_message")
            return
        if self._metrics:
            self._metrics.inc("gateway_adapter_received_total", labels={"adapter": "meshtastic"})

        future = asyncio.run_coroutine_threadsafe(self._handler(message), self._loop)
        try:
            future.result(timeout=15)
        except Exception:
            self._logger.exception("Meshtastic message handler failed external_id=%s", message.external_id)
            if self._metrics:
                self._metrics.inc("gateway_adapter_errors_total", labels={"adapter": "meshtastic"})

    def _drop_message(self, reason: str) -> None:
        if self._metrics:
            self._metrics.inc(
                "gateway_adapter_dropped_total",
                labels={"adapter": "meshtastic", "reason": reason},
            )

    def _is_startup_replay(self, message: MessageEnvelope) -> bool:
        created_at = message.created_at
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)
        cutoff = self._startup_started_at - timedelta(
            seconds=self._resilience.startup_replay_grace_seconds
        )
        return created_at < cutoff

    def _next_mqtt_packet_id(self) -> int:
        self._mqtt_packet_id = (self._mqtt_packet_id + 1) & 0xFFFFFFFF
        if self._mqtt_packet_id == 0:
            self._mqtt_packet_id = 1
        return self._mqtt_packet_id

    def _publish_mqtt_text(self, text: str) -> None:
        if self._mqtt_client is None:
            raise RuntimeError("Meshtastic MQTT client not connected")

        payload = _build_mqtt_service_envelope(
            text,
            channel_global_id=self._config.mqtt_channel_global_id,
            gateway_id=self._config.mqtt_gateway_id,
            sender_node_num=self._mqtt_sender_node_num,
            packet_id=self._next_mqtt_packet_id(),
            hop_limit=3,
            outbound_psk=self._mqtt_outbound_psk,
        )
        info = self._mqtt_client.publish(
            self._mqtt_publish_topic,
            payload=payload,
            qos=self._config.mqtt_qos,
            retain=False,
        )

        try:
            import paho.mqtt.client as mqtt

            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"Meshtastic MQTT publish failed rc={info.rc}")
        except ImportError:
            if info.rc != 0:
                raise RuntimeError(f"Meshtastic MQTT publish failed rc={info.rc}")

        info.wait_for_publish(timeout=10)
        if not info.is_published():
            raise RuntimeError("Meshtastic MQTT publish timed out")

    async def _send_with_retry(self, text: str) -> None:
        attempt = 1
        backoff_seconds = self._resilience.initial_backoff_seconds
        while True:
            try:
                if self._transport == "mqtt":
                    await asyncio.to_thread(self._publish_mqtt_text, text)
                else:
                    if self._interface is None:
                        raise RuntimeError("Meshtastic interface not connected")
                    await asyncio.to_thread(
                        self._interface.sendText,
                        text,
                        channelIndex=self._config.channel_id,
                    )
                return
            except Exception:
                if attempt >= self._resilience.max_send_attempts:
                    raise

                if self._metrics:
                    self._metrics.inc(
                        "gateway_adapter_retries_total",
                        labels={"adapter": "meshtastic", "operation": "send"},
                    )
                self._logger.warning(
                    "Meshtastic send failed on attempt %s/%s; retrying in %.1fs",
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

    def _build_outbound_chunks(self, message: MessageEnvelope) -> list[str]:
        max_chars = self._resilience.max_mesh_message_chars
        if message.source != MessageSource.SIGNAL:
            text = format_relay_text(
                source_tag=message.source.value,
                sender=message.sender_name or message.sender_id,
                body=message.body,
                max_chars=max_chars,
            )
            return [text] if text else []

        body = normalize_text(message.body).strip()
        if not body:
            return []

        if not self._config.prepend_signal_sender:
            return _split_mesh_text_chunks(body, max_chars=max_chars)

        sender = normalize_text(message.sender_name or message.sender_id).strip()
        prefix = f"[{message.source.value}] {sender}: "
        return _split_mesh_text_chunks(body, max_chars=max_chars, prefix=prefix)
