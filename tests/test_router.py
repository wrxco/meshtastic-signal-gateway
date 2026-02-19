import asyncio

from app.core.config import MeshtasticConfig, ModerationConfig, PolicyConfig
from app.core.loop_guard import LoopGuard
from app.core.models import MessageEnvelope, MessageSource
from app.core.policy import PolicyEngine
from app.core.rate_limit import SlidingWindowRateLimiter
from app.core.router import GatewayRouter
from app.storage.db import GatewayDatabase


class FakeSink:
    def __init__(self):
        self.messages = []
        self.group_members = []

    async def send(self, message):
        self.messages.append(message)

    async def list_group_members(self):
        return list(self.group_members)


def make_router(
    tmp_path,
    mode="automatic",
    auto_approve_allowlisted_signal_members=False,
    signal_admin_members=None,
    restart_gateway=None,
):
    signal_admin_members = signal_admin_members or []
    db = GatewayDatabase(str(tmp_path / "gateway.db"))
    loop_guard = LoopGuard(db)
    rate = SlidingWindowRateLimiter(max_events=10, window_seconds=60)
    policy = PolicyEngine(
        PolicyConfig(
            mesh_to_signal=True,
            signal_to_mesh=True,
            allowed_signal_members=["+15550001"],
            signal_admin_members=signal_admin_members,
            max_messages_per_minute=10,
            quiet_hours_local="",
        ),
        ModerationConfig(
            require_approval_for_signal_to_mesh=True,
            require_approval_for_mesh_to_signal=False,
            auto_approve_allowlisted_signal_members=auto_approve_allowlisted_signal_members,
        ),
        mode,
    )
    mesh_sink = FakeSink()
    signal_sink = FakeSink()
    router = GatewayRouter(
        db=db,
        loop_guard=loop_guard,
        policy=policy,
        rate_limiter=rate,
        mesh_sink=mesh_sink,
        signal_sink=signal_sink,
        meshtastic_config=MeshtasticConfig(
            transport="mqtt",
            mqtt_host="mqtt.meshtastic.org",
            mqtt_port=1883,
            mqtt_root_topic="msh/US",
            mqtt_channel_global_id="LongFast",
            mqtt_psks=["default"],
        ),
        restart_gateway=restart_gateway,
    )
    return router, db, mesh_sink, signal_sink


def test_router_mesh_to_signal_forwards(tmp_path):
    router, db, _mesh_sink, signal_sink = make_router(tmp_path)
    msg = MessageEnvelope(
        source=MessageSource.MESH,
        source_id="mesh-chan-0",
        destination_id="signal-group",
        sender_id="!node-1",
        sender_name="Node1",
        body="hello",
        external_id="m1",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "forwarded"
    assert len(signal_sink.messages) == 1
    db.close()


def test_router_signal_sender_allowlist(tmp_path):
    router, db, mesh_sink, _signal_sink = make_router(tmp_path)
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="+19990000",
        sender_name="Unknown",
        body="hello",
        external_id="s1",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "blocked"
    assert len(mesh_sink.messages) == 0
    db.close()


def test_router_conservative_mode_queues_signal_messages(tmp_path):
    router, db, mesh_sink, _signal_sink = make_router(tmp_path, mode="conservative")
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="+15550001",
        sender_name="Allowed",
        body="please relay",
        external_id="s2",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "queued"
    assert len(mesh_sink.messages) == 0
    assert len(db.list_moderation("pending")) == 1
    db.close()


def test_router_conservative_mode_auto_approves_allowlisted_signal_messages(tmp_path):
    router, db, mesh_sink, _signal_sink = make_router(
        tmp_path,
        mode="conservative",
        auto_approve_allowlisted_signal_members=True,
    )
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="+15550001",
        sender_name="Allowed",
        body="relay now",
        external_id="s3",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "forwarded"
    assert len(mesh_sink.messages) == 1
    assert len(db.list_moderation("pending")) == 0
    db.close()


def test_router_signal_admin_command_adds_allowlist_without_mesh_forward(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
    )
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw allowlist add user-uuid-2",
        external_id="s-admin-1",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "admin_command"
    assert len(mesh_sink.messages) == 0
    assert "user-uuid-2" in db.list_signal_allowlist()
    assert len(signal_sink.messages) == 1
    assert "Added to allowlist: user-uuid-2" in signal_sink.messages[0].body
    db.close()


def test_router_signal_admin_command_adds_allowlist_by_member_index(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
    )
    signal_sink.group_members = [
        {"uuid": "member-uuid-1", "number": "+15550001"},
        {"uuid": "member-uuid-2", "number": None},
    ]
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw allowlist add 2",
        external_id="s-admin-1b",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "admin_command"
    assert len(mesh_sink.messages) == 0
    assert "member-uuid-2" in db.list_signal_allowlist()
    assert "Added to allowlist: member-uuid-2" in signal_sink.messages[0].body
    db.close()


def test_router_signal_admin_command_denied_for_non_admin(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
    )
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="user-uuid-2",
        sender_name="User",
        body="/gw allowlist list",
        external_id="s-admin-2",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "blocked"
    assert len(mesh_sink.messages) == 0
    assert len(signal_sink.messages) == 1
    assert "Not authorized" in signal_sink.messages[0].body
    db.close()


def test_router_signal_admin_command_sets_mqtt_runtime_setting(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
    )
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw mqtt set server mqtt.example.net",
        external_id="s-admin-3",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "admin_command"
    assert len(mesh_sink.messages) == 0
    assert db.list_runtime_settings(prefix="meshtastic.")["meshtastic.mqtt_host"] == "mqtt.example.net"
    assert len(signal_sink.messages) == 1
    assert "Use /gw gateway restart to apply." in signal_sink.messages[0].body
    db.close()


def test_router_signal_admin_command_gateway_restart_callback(tmp_path):
    restarted = {"called": False}

    def _restart_gateway() -> None:
        restarted["called"] = True

    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
        restart_gateway=_restart_gateway,
    )
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw gateway restart",
        external_id="s-admin-4",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "admin_command"
    assert restarted["called"] is True
    assert len(mesh_sink.messages) == 0
    assert len(signal_sink.messages) == 1
    assert "Restarting gateway" in signal_sink.messages[0].body
    db.close()


def test_router_signal_admin_command_gateway_restart_cooldown(tmp_path):
    restarted = {"count": 0}

    def _restart_gateway() -> None:
        restarted["count"] += 1

    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
        restart_gateway=_restart_gateway,
    )

    msg_one = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw gateway restart",
        external_id="s-admin-4b-1",
    )
    msg_two = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw gateway restart",
        external_id="s-admin-4b-2",
    )

    result_one = asyncio.run(router.route_inbound(msg_one))
    result_two = asyncio.run(router.route_inbound(msg_two))

    assert result_one.status == "admin_command"
    assert result_two.status == "admin_command"
    assert restarted["count"] == 1
    assert len(mesh_sink.messages) == 0
    assert len(signal_sink.messages) == 2
    assert "Restarting gateway" in signal_sink.messages[0].body
    assert "Restart cooldown active." in signal_sink.messages[1].body
    db.close()


def test_router_signal_admin_command_sets_relay_prefix_immediately(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
    )
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw relay set signal-prefix off",
        external_id="s-admin-5",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "admin_command"
    assert len(mesh_sink.messages) == 0
    assert db.list_runtime_settings()["relay.signal_prefix_enabled"] == "false"
    assert len(signal_sink.messages) == 1
    assert "Applied immediately" in signal_sink.messages[0].body
    db.close()


def test_router_signal_admin_command_adds_admin_and_new_admin_can_manage(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
    )

    add_admin = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw admin add admin-uuid-2",
        external_id="s-admin-6",
    )
    result_add = asyncio.run(router.route_inbound(add_admin))

    list_admin = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-2",
        sender_name="Admin2",
        body="/gw admin list",
        external_id="s-admin-7",
    )
    result_list = asyncio.run(router.route_inbound(list_admin))

    assert result_add.status == "admin_command"
    assert result_list.status == "admin_command"
    assert len(mesh_sink.messages) == 0
    assert "admin-uuid-2" in db.list_signal_admin_members()
    assert "Admins:" in signal_sink.messages[-1].body
    db.close()


def test_router_signal_admin_command_adds_admin_by_member_index(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
    )
    signal_sink.group_members = [
        {"uuid": "member-uuid-1", "number": "+15550001"},
        {"uuid": "member-uuid-2", "number": None},
    ]
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw admin add 1",
        external_id="s-admin-6b",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "admin_command"
    assert len(mesh_sink.messages) == 0
    assert "member-uuid-1" in db.list_signal_admin_members()
    assert "Added admin: member-uuid-1" in signal_sink.messages[0].body
    db.close()


def test_router_signal_admin_command_cannot_remove_last_admin(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=[],
    )
    db.add_signal_admin_member("only-admin", added_by="seed")
    router._policy.merge_dynamic_signal_admin_members(db.list_signal_admin_members())

    remove_admin = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="only-admin",
        sender_name="OnlyAdmin",
        body="/gw admin remove only-admin",
        external_id="s-admin-8",
    )
    result = asyncio.run(router.route_inbound(remove_admin))

    assert result.status == "admin_command"
    assert len(mesh_sink.messages) == 0
    assert "Cannot remove the last remaining admin." in signal_sink.messages[-1].body
    assert "only-admin" in db.list_signal_admin_members()
    db.close()


def test_router_signal_admin_command_lists_group_member_ids(tmp_path):
    router, db, mesh_sink, signal_sink = make_router(
        tmp_path,
        mode="conservative",
        signal_admin_members=["admin-uuid-1"],
    )
    signal_sink.group_members = [
        {"uuid": "member-uuid-1", "number": "+15550001"},
        {"uuid": "member-uuid-2", "number": None},
    ]
    msg = MessageEnvelope(
        source=MessageSource.SIGNAL,
        source_id="signal-group",
        destination_id="mesh-chan-0",
        sender_id="admin-uuid-1",
        sender_name="Admin",
        body="/gw members list",
        external_id="s-admin-9",
    )

    result = asyncio.run(router.route_inbound(msg))

    assert result.status == "admin_command"
    assert len(mesh_sink.messages) == 0
    assert len(signal_sink.messages) == 1
    assert "[1] uuid=member-uuid-1 number=+15550001" in signal_sink.messages[0].body
    assert "[2] uuid=member-uuid-2 number=<hidden>" in signal_sink.messages[0].body
    assert "use index with /gw admin add <n>" in signal_sink.messages[0].body
    db.close()
