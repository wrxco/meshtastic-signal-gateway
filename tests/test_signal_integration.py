import asyncio
import json
from datetime import datetime, timezone
from unittest.mock import patch

from app.adapters.signal_client import SignalClient
from app.core.config import SignalConfig
from app.core.models import MessageEnvelope, MessageSource


class FakeHTTPResponse:
    def __init__(self, *, body: bytes = b"", lines: list[bytes] | None = None) -> None:
        self._body = body
        self._lines = lines or []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def read(self) -> bytes:
        return self._body

    def __iter__(self):
        return iter(self._lines)


def test_signal_client_connect_receive_and_send_with_mocked_http():
    config = SignalConfig(
        rpc_url="http://signal-cli:8080/api/v1/rpc",
        account_number="+15550001111",
        group_id="GROUP-123",
        auth_token="token-abc",
    )
    client = SignalClient(config, mesh_channel_id=0)

    handled_messages: list = []
    rpc_methods: list[str] = []
    auth_headers: list[str] = []

    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    event_payload = {
        "jsonrpc": "2.0",
        "method": "receive",
        "params": {
            "envelope": {
                "sourceNumber": "+15551112222",
                "sourceName": "Alice",
                "timestamp": now_ms,
                "dataMessage": {
                    "message": "hello from signal",
                    "groupInfo": {"groupId": "GROUP-123"},
                },
            }
        },
    }
    sse_lines = [
        f"data: {json.dumps(event_payload)}\n".encode("utf-8"),
        b"\n",
    ]

    def fake_urlopen(req, timeout=0, context=None):
        url = req.full_url
        auth_headers.append(req.headers.get("Authorization", ""))

        if url.endswith("/api/v1/check"):
            return FakeHTTPResponse(body=b"ok")

        if url.endswith("/api/v1/events"):
            return FakeHTTPResponse(lines=sse_lines)

        if url.endswith("/api/v1/rpc"):
            request_body = json.loads(req.data.decode("utf-8")) if req.data else {}
            rpc_methods.append(request_body.get("method", ""))
            return FakeHTTPResponse(body=b'{"jsonrpc":"2.0","result":{}}')

        raise AssertionError(f"Unexpected URL called: {url}")

    async def scenario() -> None:
        received_event = asyncio.Event()

        async def handler(message) -> None:
            handled_messages.append(message)
            received_event.set()

        client.register_handler(handler)

        with patch("app.adapters.signal_client.request.urlopen", side_effect=fake_urlopen):
            await client.connect()

            client._loop = asyncio.get_running_loop()
            client._running = True
            await asyncio.to_thread(client._consume_sse_stream)
            await asyncio.wait_for(received_event.wait(), timeout=1.0)

            outbound = MessageEnvelope(
                source=MessageSource.MESH,
                source_id="mesh-channel-0",
                destination_id="GROUP-123",
                sender_id="!meshnode",
                sender_name="Node A",
                body="hello from mesh",
                external_id="mesh:!meshnode:123",
            )
            await client.send(outbound)
            await client.stop()

    asyncio.run(scenario())

    assert len(handled_messages) == 1
    inbound = handled_messages[0]
    assert inbound.source == MessageSource.SIGNAL
    assert inbound.sender_id == "+15551112222"
    assert inbound.body == "hello from signal"

    assert "subscribeReceive" in rpc_methods
    assert "send" in rpc_methods
    assert any(value == "Bearer token-abc" for value in auth_headers)


def test_signal_client_handles_json_line_events_without_sse_prefix():
    config = SignalConfig(
        rpc_url="http://signal-cli:8080/api/v1/rpc",
        account_number="+15550001111",
        group_id="GROUP-123",
    )
    client = SignalClient(config, mesh_channel_id=0)

    handled_messages: list = []
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    json_line_payload = {
        "jsonrpc": "2.0",
        "method": "receive",
        "params": {
            "envelope": {
                "sourceNumber": "+15551112222",
                "sourceName": "Alice",
                "timestamp": now_ms,
                "dataMessage": {
                    "message": "json line event",
                    "groupInfo": {"groupId": "GROUP-123"},
                },
            }
        },
    }
    line_only_stream = [f"{json.dumps(json_line_payload)}\n".encode("utf-8")]

    def fake_urlopen(req, timeout=0, context=None):
        url = req.full_url
        if url.endswith("/api/v1/check"):
            return FakeHTTPResponse(body=b"ok")
        if url.endswith("/api/v1/events"):
            return FakeHTTPResponse(lines=line_only_stream)
        if url.endswith("/api/v1/rpc"):
            return FakeHTTPResponse(body=b'{"jsonrpc":"2.0","result":{}}')
        raise AssertionError(f"Unexpected URL called: {url}")

    async def scenario() -> None:
        received_event = asyncio.Event()

        async def handler(message) -> None:
            handled_messages.append(message)
            received_event.set()

        client.register_handler(handler)

        with patch("app.adapters.signal_client.request.urlopen", side_effect=fake_urlopen):
            await client.connect()
            client._loop = asyncio.get_running_loop()
            client._running = True
            await asyncio.to_thread(client._consume_sse_stream)
            await asyncio.wait_for(received_event.wait(), timeout=1.0)

    asyncio.run(scenario())
    assert len(handled_messages) == 1
    assert handled_messages[0].body == "json line event"
