from datetime import datetime, timedelta, timezone

from app.adapters.meshtastic_client import MeshtasticClient
from app.adapters.signal_client import SignalClient
from app.core.config import MeshtasticConfig, ResilienceConfig, SignalConfig
from app.core.models import MessageEnvelope, MessageSource
from app.core.text_guard import format_relay_text, normalize_text, truncate_text


def test_normalize_text_removes_control_and_trims():
    value = "\x00 hello\r\nworld \x07"
    assert normalize_text(value) == "hello\nworld"


def test_truncate_text_appends_suffix():
    assert truncate_text("abcdefghijklmnopqrstuvwxyz", 10) == "abcdefg..."


def test_format_relay_text_truncates_to_limit():
    result = format_relay_text(
        source_tag="signal",
        sender="Alice",
        body="x" * 100,
        max_chars=30,
    )
    assert result.startswith("[signal] Alice:")
    assert len(result) <= 30


def test_signal_replay_filter_detects_old_message():
    client = SignalClient(
        SignalConfig(
            rpc_url="http://signal-cli:8080/api/v1/rpc",
            account_number="+15550001111",
            group_id="GROUP-1",
        ),
        mesh_channel_id=0,
        resilience=ResilienceConfig(startup_replay_grace_seconds=10),
    )
    client._startup_started_at = datetime.now(timezone.utc)

    old_message = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="GROUP-1",
        destination_id="mesh-channel-0",
        sender_id="+15551112222",
        sender_name="Alice",
        body="old",
        external_id="signal:old",
        created_at=datetime.now(timezone.utc) - timedelta(seconds=60),
    )

    assert client._is_startup_replay(old_message) is True


def test_meshtastic_replay_filter_detects_old_message():
    client = MeshtasticClient(
        MeshtasticConfig(transport="tcp", host="127.0.0.1", port=4403, channel_id=0),
        resilience=ResilienceConfig(startup_replay_grace_seconds=10),
    )
    client._startup_started_at = datetime.now(timezone.utc)

    old_message = MessageEnvelope(
        source=MessageSource.MESH,
        source_id="mesh-channel-0",
        destination_id="signal-group",
        sender_id="!abcd",
        sender_name="Node",
        body="old",
        external_id="mesh:old",
        created_at=datetime.now(timezone.utc) - timedelta(seconds=60),
    )

    assert client._is_startup_replay(old_message) is True
