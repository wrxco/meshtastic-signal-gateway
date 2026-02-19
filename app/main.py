from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable

from app.adapters.meshtastic_client import MeshtasticClient
from app.adapters.signal_client import SignalClient
from app.core.config import load_config
from app.core.loop_guard import LoopGuard
from app.core.metrics import MetricsRegistry, MetricsServer
from app.core.moderation import ModerationDispatcher
from app.core.policy import PolicyEngine
from app.core.rate_limit import SlidingWindowRateLimiter
from app.core.router import GatewayRouter
from app.storage.db import GatewayDatabase


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Meshtastic <-> Signal gateway")
    parser.add_argument(
        "--config",
        required=True,
        help="Path to YAML config file",
    )
    return parser.parse_args()


def _parse_runtime_psks(raw_value: str) -> list[str] | None:
    value = raw_value.strip()
    if not value:
        return None
    try:
        parsed = json.loads(value)
        if isinstance(parsed, list):
            result = [str(item).strip() for item in parsed if str(item).strip()]
            return result or None
    except json.JSONDecodeError:
        pass

    if "," in value:
        result = [item.strip() for item in value.split(",") if item.strip()]
        return result or None
    return [value]


def _apply_runtime_overrides(config, db: GatewayDatabase) -> None:
    logger = logging.getLogger("gateway")
    runtime_settings = db.list_runtime_settings()
    if not runtime_settings:
        return

    for key, raw_value in runtime_settings.items():
        value = raw_value.strip()
        try:
            if key == "meshtastic.mqtt_host" and value:
                config.meshtastic.mqtt_host = value
            elif key == "meshtastic.mqtt_port":
                port = int(value)
                if 1 <= port <= 65535:
                    config.meshtastic.mqtt_port = port
            elif key == "meshtastic.mqtt_root_topic" and value:
                config.meshtastic.mqtt_root_topic = value
            elif key == "meshtastic.mqtt_channel_global_id" and value:
                config.meshtastic.mqtt_channel_global_id = value
            elif key == "meshtastic.mqtt_psks":
                psks = _parse_runtime_psks(value)
                if psks:
                    config.meshtastic.mqtt_psks = psks
            elif key == "relay.signal_prefix_enabled":
                lowered = value.lower()
                if lowered in {"true", "1", "yes", "on"}:
                    config.meshtastic.prepend_signal_sender = True
                elif lowered in {"false", "0", "no", "off"}:
                    config.meshtastic.prepend_signal_sender = False
        except Exception:
            logger.warning("Skipping invalid runtime setting %s=%s", key, raw_value)

    logger.info("Applied %s runtime override(s)", len(runtime_settings))


async def connect_with_retry(
    *,
    name: str,
    connect_coro: Callable[[], Awaitable[None]],
    initial_backoff_seconds: float,
    max_backoff_seconds: float,
    metrics: MetricsRegistry | None = None,
) -> None:
    logger = logging.getLogger("gateway")
    backoff_seconds = initial_backoff_seconds
    while True:
        try:
            await connect_coro()
            return
        except Exception:
            logger.exception("%s connect failed; retrying in %.1fs", name, backoff_seconds)
            if metrics:
                metrics.inc("gateway_adapter_connect_failures_total", labels={"adapter": name.lower()})
            await asyncio.sleep(backoff_seconds)
            backoff_seconds = min(
                max_backoff_seconds,
                max(backoff_seconds * 2, initial_backoff_seconds),
            )


async def run_storage_pruner(
    *,
    db: GatewayDatabase,
    prune_interval_seconds: int,
    seen_message_ttl_days: int,
    moderation_history_ttl_days: int,
    audit_log_ttl_days: int,
) -> None:
    logger = logging.getLogger("gateway.maintenance")
    logger.info(
        "Storage pruner started interval=%ss seen_ttl_days=%s moderation_ttl_days=%s audit_ttl_days=%s",
        prune_interval_seconds,
        seen_message_ttl_days,
        moderation_history_ttl_days,
        audit_log_ttl_days,
    )

    while True:
        await asyncio.sleep(prune_interval_seconds)
        now_epoch = int(time.time())
        deleted = db.prune_expired_records(
            now_epoch=now_epoch,
            seen_message_ttl_days=seen_message_ttl_days,
            moderation_history_ttl_days=moderation_history_ttl_days,
            audit_log_ttl_days=audit_log_ttl_days,
        )
        total_deleted = sum(deleted.values())
        if total_deleted > 0:
            logger.info(
                "Storage prune deleted seen=%s moderation=%s audit=%s total=%s",
                deleted["seen_messages"],
                deleted["moderation_queue"],
                deleted["audit_log"],
                total_deleted,
            )


async def run(config_path: str) -> None:
    config = load_config(config_path)

    db = GatewayDatabase(config.storage.sqlite_path)
    _apply_runtime_overrides(config, db)
    metrics = MetricsRegistry()
    metrics_server = MetricsServer(
        registry=metrics,
        bind_host=config.metrics.bind_host,
        bind_port=config.metrics.bind_port,
        enabled=config.metrics.enabled,
    )
    metrics.set_gauge("gateway_up", 1.0)
    loop_guard = LoopGuard(db)
    rate_limiter = SlidingWindowRateLimiter(
        config.policy.max_messages_per_minute,
        60,
        max_keys=config.policy.max_tracked_senders,
    )
    policy_engine = PolicyEngine(config.policy, config.moderation, config.mode)
    policy_engine.merge_dynamic_allowed_signal_members(db.list_signal_allowlist())
    policy_engine.merge_dynamic_signal_admin_members(db.list_signal_admin_members())

    def request_gateway_restart() -> None:
        logging.getLogger("gateway").warning("Gateway restart requested via Signal admin command")
        loop = asyncio.get_running_loop()
        loop.call_later(0.75, os._exit, 0)

    mesh_client = MeshtasticClient(
        config.meshtastic,
        resilience=config.resilience,
        metrics=metrics,
    )
    signal_client = SignalClient(
        config.signal,
        mesh_channel_id=config.meshtastic.channel_id,
        resilience=config.resilience,
        metrics=metrics,
    )
    moderation_dispatcher = ModerationDispatcher(
        db=db,
        mesh_sink=mesh_client,
        signal_sink=signal_client,
        metrics=metrics,
    )

    router = GatewayRouter(
        db=db,
        loop_guard=loop_guard,
        policy=policy_engine,
        rate_limiter=rate_limiter,
        mesh_sink=mesh_client,
        signal_sink=signal_client,
        meshtastic_config=config.meshtastic,
        restart_gateway=request_gateway_restart,
        restart_cooldown_seconds=config.policy.admin_restart_cooldown_seconds,
        metrics=metrics,
    )

    mesh_client.register_handler(router.route_inbound)
    signal_client.register_handler(router.route_inbound)

    await connect_with_retry(
        name="Meshtastic",
        connect_coro=mesh_client.connect,
        initial_backoff_seconds=config.resilience.initial_backoff_seconds,
        max_backoff_seconds=config.resilience.max_backoff_seconds,
        metrics=metrics,
    )
    await connect_with_retry(
        name="Signal",
        connect_coro=signal_client.connect,
        initial_backoff_seconds=config.resilience.initial_backoff_seconds,
        max_backoff_seconds=config.resilience.max_backoff_seconds,
        metrics=metrics,
    )

    logging.getLogger("gateway").info(
        "Gateway started mode=%s signal_group=%s", config.mode, config.signal.group_id
    )

    try:
        await asyncio.gather(
            mesh_client.run(),
            signal_client.run(),
            moderation_dispatcher.run(),
            metrics_server.run(),
            run_storage_pruner(
                db=db,
                prune_interval_seconds=config.storage.prune_interval_seconds,
                seen_message_ttl_days=config.storage.seen_message_ttl_days,
                moderation_history_ttl_days=config.storage.moderation_history_ttl_days,
                audit_log_ttl_days=config.storage.audit_log_ttl_days,
            ),
        )
    finally:
        metrics.set_gauge("gateway_up", 0.0)
        await metrics_server.stop()
        await moderation_dispatcher.stop()
        await mesh_client.stop()
        await signal_client.stop()
        db.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    args = parse_args()
    asyncio.run(run(args.config))


if __name__ == "__main__":
    main()
