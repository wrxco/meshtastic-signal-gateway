import asyncio
import sys
import types
from unittest.mock import patch

from app.adapters.meshtastic_client import MeshtasticClient
from app.core.config import MeshtasticConfig, ResilienceConfig
from app.core.models import MessageEnvelope, MessageSource


class FakeTCPInterface:
    last_instance = None

    def __init__(self, hostname: str, portNumber: int) -> None:
        self.hostname = hostname
        self.port = portNumber
        self.sent_messages: list[tuple[str, int]] = []
        self.closed = False
        FakeTCPInterface.last_instance = self

    def sendText(self, text: str, channelIndex: int) -> None:
        self.sent_messages.append((text, channelIndex))

    def close(self) -> None:
        self.closed = True


class FakeSerialInterface(FakeTCPInterface):
    def __init__(self, devPath: str, baudrate: int) -> None:
        super().__init__(hostname=devPath, portNumber=baudrate)


class FakePub:
    def __init__(self) -> None:
        self._callback = None
        self._topic = None
        self.unsubscribed = False

    def subscribe(self, callback, topic: str) -> None:
        self._callback = callback
        self._topic = topic

    def unsubscribe(self, callback, topic: str) -> None:
        if self._callback == callback and self._topic == topic:
            self.unsubscribed = True

    def emit(self, packet: dict) -> None:
        assert self._callback is not None
        self._callback(packet=packet, interface=None)


def test_meshtastic_client_connect_receive_send_and_stop_with_mocked_modules():
    fake_pub = FakePub()

    meshtastic_module = types.ModuleType("meshtastic")
    meshtastic_module.tcp_interface = types.SimpleNamespace(TCPInterface=FakeTCPInterface)
    meshtastic_module.serial_interface = types.SimpleNamespace(SerialInterface=FakeSerialInterface)

    pubsub_module = types.ModuleType("pubsub")
    pubsub_module.pub = fake_pub

    config = MeshtasticConfig(
        transport="tcp",
        host="192.168.1.50",
        port=4403,
        channel_id=0,
    )
    client = MeshtasticClient(config)

    received_messages: list = []

    async def scenario() -> None:
        received_event = asyncio.Event()

        async def handler(message) -> None:
            received_messages.append(message)
            received_event.set()

        client.register_handler(handler)

        with patch.dict(sys.modules, {"meshtastic": meshtastic_module, "pubsub": pubsub_module}):
            await client.connect()

            client._running = True
            inbound_packet = {
                "fromId": "!abcd",
                "fromLongName": "Node A",
                "id": 99,
                "channel": 0,
                "decoded": {"text": "mesh inbound"},
            }
            await asyncio.to_thread(fake_pub.emit, inbound_packet)
            await asyncio.wait_for(received_event.wait(), timeout=1.0)

            outbound = MessageEnvelope(
                source=MessageSource.SIGNAL,
                source_id="GROUP-123",
                destination_id="mesh-channel-0",
                sender_id="+15551112222",
                sender_name="Alice",
                body="signal outbound",
                external_id="signal:+15551112222:123",
            )
            await client.send(outbound)
            await client.stop()

    asyncio.run(scenario())

    assert len(received_messages) == 1
    inbound = received_messages[0]
    assert inbound.source == MessageSource.MESH
    assert inbound.sender_id == "!abcd"
    assert inbound.body == "mesh inbound"

    interface = FakeTCPInterface.last_instance
    assert interface is not None
    assert interface.hostname == "192.168.1.50"
    assert interface.port == 4403
    assert len(interface.sent_messages) == 1
    sent_text, sent_channel = interface.sent_messages[0]
    assert "signal outbound" in sent_text
    assert sent_channel == 0
    assert interface.closed is True

    assert fake_pub.unsubscribed is True


def test_meshtastic_client_send_without_signal_prefix_when_disabled():
    fake_pub = FakePub()

    meshtastic_module = types.ModuleType("meshtastic")
    meshtastic_module.tcp_interface = types.SimpleNamespace(TCPInterface=FakeTCPInterface)
    meshtastic_module.serial_interface = types.SimpleNamespace(SerialInterface=FakeSerialInterface)

    pubsub_module = types.ModuleType("pubsub")
    pubsub_module.pub = fake_pub

    config = MeshtasticConfig(
        transport="tcp",
        host="192.168.1.50",
        port=4403,
        channel_id=0,
        prepend_signal_sender=False,
    )
    client = MeshtasticClient(config)

    async def scenario() -> None:
        async def handler(_message) -> None:
            return

        client.register_handler(handler)

        with patch.dict(sys.modules, {"meshtastic": meshtastic_module, "pubsub": pubsub_module}):
            await client.connect()
            outbound = MessageEnvelope(
                source=MessageSource.SIGNAL,
                source_id="GROUP-123",
                destination_id="mesh-channel-0",
                sender_id="+15551112222",
                sender_name="Alice",
                body="raw message",
                external_id="signal:+15551112222:456",
            )
            await client.send(outbound)
            await client.stop()

    asyncio.run(scenario())

    interface = FakeTCPInterface.last_instance
    assert interface is not None
    sent_text, _sent_channel = interface.sent_messages[0]
    assert sent_text == "raw message"


def test_meshtastic_client_chunks_long_signal_message_into_parts():
    fake_pub = FakePub()

    meshtastic_module = types.ModuleType("meshtastic")
    meshtastic_module.tcp_interface = types.SimpleNamespace(TCPInterface=FakeTCPInterface)
    meshtastic_module.serial_interface = types.SimpleNamespace(SerialInterface=FakeSerialInterface)

    pubsub_module = types.ModuleType("pubsub")
    pubsub_module.pub = fake_pub

    config = MeshtasticConfig(
        transport="tcp",
        host="192.168.1.50",
        port=4403,
        channel_id=0,
        prepend_signal_sender=False,
    )
    client = MeshtasticClient(
        config,
        resilience=ResilienceConfig(max_mesh_message_chars=20),
    )

    async def scenario() -> None:
        async def handler(_message) -> None:
            return

        client.register_handler(handler)

        with patch.dict(sys.modules, {"meshtastic": meshtastic_module, "pubsub": pubsub_module}):
            await client.connect()
            outbound = MessageEnvelope(
                source=MessageSource.SIGNAL,
                source_id="GROUP-123",
                destination_id="mesh-channel-0",
                sender_id="+15551112222",
                sender_name="Alice",
                body="abcdefghijklmnopqrstuvwxyz0123456789",
                external_id="signal:+15551112222:789",
            )
            await client.send(outbound)
            await client.stop()

    asyncio.run(scenario())

    interface = FakeTCPInterface.last_instance
    assert interface is not None
    sent_payloads = [text for text, _channel in interface.sent_messages]
    assert sent_payloads == [
        "abcdefghijklmn (1/3)",
        "opqrstuvwxyz01 (2/3)",
        "23456789 (3/3)",
    ]
