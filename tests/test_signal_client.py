from unittest.mock import patch

from app.adapters.signal_client import SignalClient, _derive_endpoint, _normalize_signal_event
from app.core.config import ResilienceConfig, SignalConfig
from app.core.models import MessageSource
import asyncio


def test_derive_endpoint_from_rpc_url():
    assert (
        _derive_endpoint("http://signal-cli:8080/api/v1/rpc", "events")
        == "http://signal-cli:8080/api/v1/events"
    )
    assert (
        _derive_endpoint("http://localhost:8080/custom/rpc", "check")
        == "http://localhost:8080/custom/rpc/check"
    )


def test_normalize_signal_event_for_target_group():
    payload = {
        "jsonrpc": "2.0",
        "method": "receive",
        "params": {
            "result": {
                "envelope": {
                    "sourceNumber": "+15550001111",
                    "sourceName": "Alice",
                    "timestamp": 1739900000000,
                    "dataMessage": {
                        "message": "hello mesh",
                        "groupInfo": {"groupId": "GROUP-123"},
                    },
                }
            }
        },
    }

    message = _normalize_signal_event(
        payload,
        target_group_id="GROUP-123",
        mesh_channel_id=0,
    )

    assert message is not None
    assert message.source == MessageSource.SIGNAL
    assert message.sender_id == "+15550001111"
    assert message.sender_name == "Alice"
    assert message.body == "hello mesh"
    assert message.source_id == "GROUP-123"
    assert message.destination_id == "mesh-channel-0"
    assert message.external_id.startswith("signal:+15550001111:")


def test_normalize_signal_event_accepts_top_level_envelope_without_method():
    payload = {
        "envelope": {
            "sourceNumber": None,
            "sourceUuid": "1e9c31f2-a50a-41ca-b3eb-1160ed40645c",
            "sourceName": "Brian",
            "timestamp": 1739900000000,
            "dataMessage": {
                "message": "hello from top-level envelope",
                "groupInfo": {"groupId": "GROUP-123"},
            },
        },
        "account": "+15550001111",
    }

    message = _normalize_signal_event(
        payload,
        target_group_id="GROUP-123",
        mesh_channel_id=0,
    )

    assert message is not None
    assert message.source == MessageSource.SIGNAL
    assert message.sender_id == "1e9c31f2-a50a-41ca-b3eb-1160ed40645c"
    assert message.body == "hello from top-level envelope"


def test_normalize_signal_event_ignores_non_target_group():
    payload = {
        "jsonrpc": "2.0",
        "method": "receive",
        "params": {
            "envelope": {
                "sourceNumber": "+15550001111",
                "timestamp": 1739900000000,
                "dataMessage": {
                    "message": "ignore me",
                    "groupInfo": {"groupId": "OTHER-GROUP"},
                },
            }
        },
    }

    message = _normalize_signal_event(
        payload,
        target_group_id="GROUP-123",
        mesh_channel_id=0,
    )

    assert message is None


def test_normalize_signal_event_accepts_sync_sent_message():
    payload = {
        "jsonrpc": "2.0",
        "method": "receive",
        "params": {
            "envelope": {
                "sourceNumber": "+15550001111",
                "sourceName": "Alice",
                "timestamp": 1739900000000,
                "syncMessage": {
                    "sentMessage": {
                        "timestamp": 1739900001234,
                        "message": "hello from linked device",
                        "groupInfo": {"groupId": "GROUP-123"},
                    }
                },
            }
        },
    }

    message = _normalize_signal_event(
        payload,
        target_group_id="GROUP-123",
        mesh_channel_id=0,
        own_account_number="+15550001111",
    )

    assert message is not None
    assert message.source == MessageSource.SIGNAL
    assert message.body == "hello from linked device"
    assert message.source_id == "GROUP-123"
    assert message.destination_id == "mesh-channel-0"


def test_normalize_signal_event_ignores_gateway_mesh_echo_sync():
    payload = {
        "jsonrpc": "2.0",
        "method": "receive",
        "params": {
            "envelope": {
                "sourceNumber": "+15550001111",
                "timestamp": 1739900000000,
                "syncMessage": {
                    "sentMessage": {
                        "timestamp": 1739900001234,
                        "message": "[mesh] Node A: hello",
                        "groupInfo": {"groupId": "GROUP-123"},
                    }
                },
            }
        },
    }

    message = _normalize_signal_event(
        payload,
        target_group_id="GROUP-123",
        mesh_channel_id=0,
        own_account_number="+15550001111",
    )

    assert message is None


def test_process_sse_event_skips_oversized_payload_before_json_parse():
    client = SignalClient(
        SignalConfig(
            rpc_url="http://signal-cli:8080/api/v1/rpc",
            account_number="+15550001111",
            group_id="GROUP-123",
        ),
        mesh_channel_id=0,
        resilience=ResilienceConfig(max_inbound_event_chars=10),
    )

    oversized = '{"jsonrpc":"2.0","method":"receive"}'
    with patch("app.adapters.signal_client.json.loads", side_effect=AssertionError("should not parse")):
        client._process_sse_event([oversized])


def test_signal_client_list_group_members_for_target_group():
    client = SignalClient(
        SignalConfig(
            rpc_url="http://signal-cli:8080/api/v1/rpc",
            account_number="+15550001111",
            group_id="GROUP-123",
        ),
        mesh_channel_id=0,
    )

    async def fake_post_rpc_with_retry(payload, *, operation_name):
        assert payload["method"] == "listGroups"
        assert operation_name == "listGroups"
        return {
            "jsonrpc": "2.0",
            "id": "list-groups",
            "result": [
                {
                    "id": "GROUP-123",
                    "members": [
                        {"number": "+15550001111", "uuid": "uuid-1"},
                        {"number": None, "uuid": "uuid-2"},
                    ],
                }
            ],
        }

    client._post_rpc_with_retry = fake_post_rpc_with_retry  # type: ignore[method-assign]
    members = asyncio.run(client.list_group_members())

    assert members == [
        {"uuid": "uuid-1", "number": "+15550001111"},
        {"uuid": "uuid-2", "number": None},
    ]
