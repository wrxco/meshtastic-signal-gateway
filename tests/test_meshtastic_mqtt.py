from datetime import datetime, timezone

from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2

from app.adapters.meshtastic_client import (
    _DEFAULT_CHANNEL_PSK,
    _NO_ENCRYPTION_PSK,
    _aes_ctr_crypt,
    _build_mqtt_service_envelope,
    _compute_channel_hash,
    _extract_mqtt_text_message,
    _meshtastic_ctr_nonce,
    _mqtt_topic_prefix,
)


def _build_inbound_envelope(
    *,
    channel_id: str = "LongFast",
    sender_num: int = 0x12345678,
    text: str = "hello mesh",
) -> bytes:
    packet = mesh_pb2.MeshPacket()
    setattr(packet, "from", sender_num)
    packet.to = 0xFFFFFFFF
    packet.id = 42
    packet.rx_time = int(datetime.now(timezone.utc).timestamp())
    packet.decoded.portnum = portnums_pb2.TEXT_MESSAGE_APP
    packet.decoded.payload = text.encode("utf-8")

    env = mqtt_pb2.ServiceEnvelope(
        packet=packet,
        channel_id=channel_id,
        gateway_id="!abcdef01",
    )
    return env.SerializeToString()


def _build_encrypted_inbound_envelope(
    *,
    channel_id: str = "LongFast",
    sender_num: int = 0x12345678,
    text: str = "hello encrypted",
) -> bytes:
    data = mesh_pb2.Data()
    data.portnum = portnums_pb2.TEXT_MESSAGE_APP
    data.payload = text.encode("utf-8")

    packet = mesh_pb2.MeshPacket()
    setattr(packet, "from", sender_num)
    packet.to = 0xFFFFFFFF
    packet.id = 99
    packet.rx_time = int(datetime.now(timezone.utc).timestamp())
    packet.encrypted = _aes_ctr_crypt(
        data.SerializeToString(),
        key=_DEFAULT_CHANNEL_PSK,
        nonce=_meshtastic_ctr_nonce(packet_id=int(packet.id), sender_node_num=sender_num),
    )

    env = mqtt_pb2.ServiceEnvelope(
        packet=packet,
        channel_id=channel_id,
        gateway_id="!abcdef01",
    )
    return env.SerializeToString()


def test_extract_mqtt_text_message_success():
    payload = _build_inbound_envelope()
    msg, reason = _extract_mqtt_text_message(payload, target_channel_global_id="LongFast")

    assert reason == "ok"
    assert msg is not None
    assert msg.sender_id == "!12345678"
    assert msg.body == "hello mesh"
    assert msg.source_id == "mesh-mqtt-LongFast"


def test_extract_mqtt_text_message_filters_other_channel():
    payload = _build_inbound_envelope(channel_id="OtherChan")
    msg, reason = _extract_mqtt_text_message(payload, target_channel_global_id="LongFast")

    assert msg is None
    assert reason == "channel_mismatch"


def test_extract_mqtt_text_message_rejects_encrypted_packet():
    packet = mesh_pb2.MeshPacket()
    setattr(packet, "from", 0x12345678)
    packet.to = 0xFFFFFFFF
    packet.id = 101
    packet.encrypted = b"\x01\x02"

    env = mqtt_pb2.ServiceEnvelope(packet=packet, channel_id="LongFast", gateway_id="!abcdef01")
    msg, reason = _extract_mqtt_text_message(
        env.SerializeToString(),
        target_channel_global_id="LongFast",
    )

    assert msg is None
    assert reason == "decrypt_failed"


def test_extract_mqtt_text_message_decrypts_default_public_key():
    payload = _build_encrypted_inbound_envelope(text="hello from encrypted mesh")
    msg, reason = _extract_mqtt_text_message(payload, target_channel_global_id="LongFast")

    assert reason == "ok"
    assert msg is not None
    assert msg.sender_id == "!12345678"
    assert msg.body == "hello from encrypted mesh"


def test_build_mqtt_service_envelope_sets_expected_fields():
    payload = _build_mqtt_service_envelope(
        "hello from signal",
        channel_global_id="LongFast",
        gateway_id="!1234abcd",
        sender_node_num=0x1234ABCD,
        packet_id=777,
        hop_limit=3,
        outbound_psk=_DEFAULT_CHANNEL_PSK,
    )
    env = mqtt_pb2.ServiceEnvelope()
    env.ParseFromString(payload)

    assert env.channel_id == "LongFast"
    assert env.gateway_id == "!1234abcd"
    assert int(env.packet.channel) == _compute_channel_hash("LongFast", _DEFAULT_CHANNEL_PSK)
    assert bytes(env.packet.encrypted)
    decrypted_data = _aes_ctr_crypt(
        bytes(env.packet.encrypted),
        key=_DEFAULT_CHANNEL_PSK,
        nonce=_meshtastic_ctr_nonce(packet_id=int(env.packet.id), sender_node_num=0x1234ABCD),
    )
    data = mesh_pb2.Data()
    data.ParseFromString(decrypted_data)
    assert data.portnum == portnums_pb2.TEXT_MESSAGE_APP
    assert bytes(data.payload) == b"hello from signal"
    assert int(env.packet.id) == 777


def test_mqtt_topic_prefix_trims_trailing_slash():
    assert _mqtt_topic_prefix("msh/US/") == "msh/US/2/e"


def test_build_mqtt_service_envelope_unencrypted_when_psk_none():
    payload = _build_mqtt_service_envelope(
        "hello plaintext",
        channel_global_id="LongFast",
        gateway_id="!1234abcd",
        sender_node_num=0x1234ABCD,
        packet_id=778,
        hop_limit=3,
        outbound_psk=_NO_ENCRYPTION_PSK,
    )
    env = mqtt_pb2.ServiceEnvelope()
    env.ParseFromString(payload)

    assert not bytes(env.packet.encrypted)
    assert env.packet.decoded.portnum == portnums_pb2.TEXT_MESSAGE_APP
    assert bytes(env.packet.decoded.payload) == b"hello plaintext"
