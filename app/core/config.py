from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


@dataclass(slots=True)
class MeshtasticConfig:
    transport: str = "tcp"
    host: str = "127.0.0.1"
    port: int = 4403
    serial_port: str | None = None
    baudrate: int = 115200
    channel_id: int = 0
    mqtt_host: str = "mqtt.meshtastic.org"
    mqtt_port: int = 1883
    mqtt_username: str = ""
    mqtt_password: str = ""
    mqtt_use_tls: bool = False
    mqtt_insecure_tls: bool = False
    mqtt_keepalive_seconds: int = 60
    mqtt_root_topic: str = "msh/US"
    mqtt_channel_global_id: str = "LongFast"
    mqtt_gateway_id: str = "!00000000"
    mqtt_qos: int = 1
    mqtt_psks: list[str] = field(default_factory=lambda: ["default"])
    prepend_signal_sender: bool = True


@dataclass(slots=True)
class SignalConfig:
    rpc_url: str = "http://signal-cli:8080/api/v1/rpc"
    account_number: str = ""
    group_id: str = ""
    auth_token: str = ""
    verify_tls: bool = True
    ca_bundle_path: str | None = None
    connect_timeout_seconds: int = 10
    stream_timeout_seconds: int = 65


@dataclass(slots=True)
class PolicyConfig:
    mesh_to_signal: bool = True
    signal_to_mesh: bool = True
    allowed_signal_members: list[str] = field(default_factory=list)
    signal_admin_members: list[str] = field(default_factory=list)
    max_messages_per_minute: int = 20
    max_tracked_senders: int = 5000
    admin_restart_cooldown_seconds: int = 120
    quiet_hours_local: str = ""


@dataclass(slots=True)
class ModerationConfig:
    require_approval_for_signal_to_mesh: bool = True
    require_approval_for_mesh_to_signal: bool = False
    auto_approve_allowlisted_signal_members: bool = False


@dataclass(slots=True)
class StorageConfig:
    sqlite_path: str = "/data/gateway.db"
    prune_interval_seconds: int = 3600
    seen_message_ttl_days: int = 7
    moderation_history_ttl_days: int = 30
    audit_log_ttl_days: int = 30


@dataclass(slots=True)
class ResilienceConfig:
    startup_replay_grace_seconds: int = 30
    initial_backoff_seconds: float = 1.0
    max_backoff_seconds: float = 30.0
    max_send_attempts: int = 3
    max_signal_message_chars: int = 1800
    max_mesh_message_chars: int = 180
    max_inbound_event_chars: int = 8192
    max_inbound_message_chars: int = 1800


@dataclass(slots=True)
class MetricsConfig:
    enabled: bool = True
    bind_host: str = "0.0.0.0"
    bind_port: int = 9108


@dataclass(slots=True)
class AppConfig:
    mode: str = "conservative"
    meshtastic: MeshtasticConfig = field(default_factory=MeshtasticConfig)
    signal: SignalConfig = field(default_factory=SignalConfig)
    policy: PolicyConfig = field(default_factory=PolicyConfig)
    moderation: ModerationConfig = field(default_factory=ModerationConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    resilience: ResilienceConfig = field(default_factory=ResilienceConfig)
    metrics: MetricsConfig = field(default_factory=MetricsConfig)


def _merge_dataclass(instance, raw: dict) -> None:
    for key, value in raw.items():
        if hasattr(instance, key):
            setattr(instance, key, value)


def load_config(path: str | Path) -> AppConfig:
    import yaml

    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}

    config = AppConfig()
    if "mode" in raw:
        config.mode = str(raw["mode"]).strip().lower()

    _merge_dataclass(config.meshtastic, raw.get("meshtastic", {}))
    _merge_dataclass(config.signal, raw.get("signal", {}))
    _merge_dataclass(config.policy, raw.get("policy", {}))
    _merge_dataclass(config.moderation, raw.get("moderation", {}))
    _merge_dataclass(config.storage, raw.get("storage", {}))
    _merge_dataclass(config.resilience, raw.get("resilience", {}))
    _merge_dataclass(config.metrics, raw.get("metrics", {}))

    if config.mode not in {"conservative", "automatic"}:
        raise ValueError("mode must be one of: conservative, automatic")
    transport = config.meshtastic.transport.strip().lower()
    if transport not in {"tcp", "serial", "mqtt"}:
        raise ValueError("meshtastic.transport must be one of: tcp, serial, mqtt")
    if config.meshtastic.port < 1 or config.meshtastic.port > 65535:
        raise ValueError("meshtastic.port must be between 1 and 65535")
    if config.meshtastic.channel_id < 0:
        raise ValueError("meshtastic.channel_id must be >= 0")
    if config.meshtastic.mqtt_port < 1 or config.meshtastic.mqtt_port > 65535:
        raise ValueError("meshtastic.mqtt_port must be between 1 and 65535")
    if config.meshtastic.mqtt_keepalive_seconds < 5:
        raise ValueError("meshtastic.mqtt_keepalive_seconds must be >= 5")
    if config.meshtastic.mqtt_qos not in {0, 1, 2}:
        raise ValueError("meshtastic.mqtt_qos must be 0, 1, or 2")
    if isinstance(config.meshtastic.mqtt_psks, str):
        config.meshtastic.mqtt_psks = [config.meshtastic.mqtt_psks]
    if not isinstance(config.meshtastic.mqtt_psks, list) or not all(
        isinstance(item, str) for item in config.meshtastic.mqtt_psks
    ):
        raise ValueError("meshtastic.mqtt_psks must be a list of strings")
    if not isinstance(config.meshtastic.prepend_signal_sender, bool):
        raise ValueError("meshtastic.prepend_signal_sender must be true or false")
    if not isinstance(config.moderation.auto_approve_allowlisted_signal_members, bool):
        raise ValueError("moderation.auto_approve_allowlisted_signal_members must be true or false")
    if not isinstance(config.policy.allowed_signal_members, list) or not all(
        isinstance(item, str) for item in config.policy.allowed_signal_members
    ):
        raise ValueError("policy.allowed_signal_members must be a list of strings")
    if not isinstance(config.policy.signal_admin_members, list) or not all(
        isinstance(item, str) for item in config.policy.signal_admin_members
    ):
        raise ValueError("policy.signal_admin_members must be a list of strings")
    if config.policy.max_tracked_senders < 100:
        raise ValueError("policy.max_tracked_senders must be >= 100")
    if config.policy.admin_restart_cooldown_seconds < 0:
        raise ValueError("policy.admin_restart_cooldown_seconds must be >= 0")
    if transport == "serial" and not config.meshtastic.serial_port:
        raise ValueError("meshtastic.serial_port is required for serial transport")
    if transport == "mqtt":
        if not config.meshtastic.mqtt_host.strip():
            raise ValueError("meshtastic.mqtt_host is required for mqtt transport")
        if not config.meshtastic.mqtt_root_topic.strip():
            raise ValueError("meshtastic.mqtt_root_topic is required for mqtt transport")
        if not config.meshtastic.mqtt_channel_global_id.strip():
            raise ValueError("meshtastic.mqtt_channel_global_id is required for mqtt transport")
        if not config.meshtastic.mqtt_gateway_id.strip():
            raise ValueError("meshtastic.mqtt_gateway_id is required for mqtt transport")
    if not config.signal.account_number:
        raise ValueError("signal.account_number is required")
    if not config.signal.group_id:
        raise ValueError("signal.group_id is required")
    if config.resilience.max_send_attempts < 1:
        raise ValueError("resilience.max_send_attempts must be >= 1")
    if config.resilience.max_mesh_message_chars < 10:
        raise ValueError("resilience.max_mesh_message_chars must be >= 10")
    if config.resilience.max_signal_message_chars < 10:
        raise ValueError("resilience.max_signal_message_chars must be >= 10")
    if config.resilience.max_inbound_event_chars < 128:
        raise ValueError("resilience.max_inbound_event_chars must be >= 128")
    if config.resilience.max_inbound_message_chars < 10:
        raise ValueError("resilience.max_inbound_message_chars must be >= 10")
    if config.signal.connect_timeout_seconds < 1:
        raise ValueError("signal.connect_timeout_seconds must be >= 1")
    if config.signal.stream_timeout_seconds < 5:
        raise ValueError("signal.stream_timeout_seconds must be >= 5")
    if config.metrics.bind_port < 1 or config.metrics.bind_port > 65535:
        raise ValueError("metrics.bind_port must be between 1 and 65535")
    if config.storage.prune_interval_seconds < 60:
        raise ValueError("storage.prune_interval_seconds must be >= 60")
    if config.storage.seen_message_ttl_days < 1:
        raise ValueError("storage.seen_message_ttl_days must be >= 1")
    if config.storage.moderation_history_ttl_days < 1:
        raise ValueError("storage.moderation_history_ttl_days must be >= 1")
    if config.storage.audit_log_ttl_days < 1:
        raise ValueError("storage.audit_log_ttl_days must be >= 1")

    return config
