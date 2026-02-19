from app.adapters.meshtastic_client import _extract_mesh_text, _normalize_mesh_packet
from app.core.models import MessageSource


def test_extract_mesh_text_from_decoded_text():
    packet = {"decoded": {"text": "hello from mesh"}}
    assert _extract_mesh_text(packet) == "hello from mesh"


def test_extract_mesh_text_from_payload_bytes():
    packet = {"decoded": {"payload": b"hello payload"}}
    assert _extract_mesh_text(packet) == "hello payload"


def test_normalize_mesh_packet_filters_non_target_channel():
    packet = {
        "fromId": "!abcd",
        "id": 42,
        "channel": 1,
        "decoded": {"text": "ignore me"},
    }

    msg = _normalize_mesh_packet(packet, target_channel_id=0)
    assert msg is None


def test_normalize_mesh_packet_maps_message_fields():
    packet = {
        "fromId": "!abcd",
        "fromLongName": "Node A",
        "id": 42,
        "channel": 0,
        "rxTime": 1739900000,
        "decoded": {"text": "relay this"},
    }

    msg = _normalize_mesh_packet(packet, target_channel_id=0)

    assert msg is not None
    assert msg.source == MessageSource.MESH
    assert msg.source_id == "mesh-channel-0"
    assert msg.sender_id == "!abcd"
    assert msg.sender_name == "Node A"
    assert msg.body == "relay this"
    assert msg.external_id == "mesh:!abcd:42"
