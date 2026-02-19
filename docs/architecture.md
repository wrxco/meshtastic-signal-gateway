# Architecture

This document describes the runtime architecture of the Meshtastic <-> Signal gateway.

## Goals

- Relay messages between one Signal group and one Meshtastic channel.
- Prevent loops, duplicates, and noisy replay on restart.
- Support conservative moderation workflows and fully automatic forwarding.
- Allow controlled runtime management from Signal admin commands.

## Runtime Components

- `app.main`
- `app.adapters.signal_client.SignalClient`
- `app.adapters.meshtastic_client.MeshtasticClient`
- `app.core.router.GatewayRouter`
- `app.core.policy.PolicyEngine`
- `app.core.loop_guard.LoopGuard`
- `app.core.rate_limit.SlidingWindowRateLimiter`
- `app.core.moderation.ModerationDispatcher`
- `app.core.metrics.MetricsServer` and `MetricsRegistry`
- `app.storage.db.GatewayDatabase`
- periodic storage pruner task (retention cleanup)

Metrics server exposes:
- `/metrics` for Prometheus scraping
- `/` and `/stats` for human dashboard

## High-Level Data Flow

```mermaid
flowchart LR
  SG["Signal Group"] --> SC["SignalClient"]
  SC --> RT["GatewayRouter"]
  RT -->|allowed| MC["MeshtasticClient"]
  RT -->|queued| MQ["moderation_queue (SQLite)"]
  MD["ModerationDispatcher"] --> MQ
  MQ --> MD
  MD -->|approved dispatch| MC

  ME["Meshtastic Channel"] --> MC
  MC --> RT
  RT -->|allowed| SC

  RT --> DB["GatewayDatabase (SQLite)"]
  RT --> MT["MetricsRegistry"]
  SC --> MT
  MC --> MT
  MD --> MT
  MS["MetricsServer :9108"] --> MT
```

## Message Processing Pipeline

All inbound messages (from Signal or Meshtastic) pass through the same router pipeline:

1. Deduplication check (`LoopGuard` + stored IDs)
2. Sender rate-limit check
3. Signal admin command interception (`/gw ...`) for Signal-origin messages
4. Policy evaluation (`allow`, `block`, `queue for approval`)
5. Immediate forward or moderation queue write

If queued:
- `ModerationDispatcher` consumes `approved` entries and performs delivery
- status transitions: `pending -> approved -> dispatching -> dispatched|failed`

## Transport Model

### Signal Side

- Uses `signal-cli` JSON-RPC + event stream (SSE).
- Normalizes inbound group messages into internal `MessageEnvelope`.
- Sends admin replies and forwarded mesh traffic back into the configured group.

### Meshtastic Side

- Supports local radio transports (`tcp`, `serial`) and MQTT transport.
- MQTT mode subscribes/publishes `ServiceEnvelope` on Meshtastic topic paths.
- Inbound decryption attempts keys in `meshtastic.mqtt_psks` order.
- Outbound MQTT encryption uses the first key in `meshtastic.mqtt_psks`.
- Signal->mesh oversized bodies are split into numbered chunks (bounded by `resilience.max_mesh_message_chars`).

## State and Persistence

SQLite stores:

- Seen external IDs (dedupe)
- Moderation queue and status history
- Audit events
- Dynamic Signal allowlist members
- Dynamic Signal admin members
- Runtime overrides (`runtime_settings`)
- retention cleanup state (time-based pruning of seen/audit/terminal moderation rows)

Key runtime override examples:

- `meshtastic.mqtt_host`
- `meshtastic.mqtt_port`
- `meshtastic.mqtt_root_topic`
- `meshtastic.mqtt_channel_global_id`
- `meshtastic.mqtt_psks`
- `relay.signal_prefix_enabled`

Precedence:

1. YAML config (`config/config.yaml`)
2. Runtime overrides from SQLite

## Signal Admin Control Plane

Admin commands are chat-native and handled locally by router logic:

- Allowlist management
- Admin membership management
- Group member listing (index-friendly)
- MQTT runtime setting show/set/clear
- Relay prefix show/set/clear
- Gateway restart request for runtime MQTT apply
- restart requests are cooldown-limited

Command messages are not relayed to Meshtastic.

## Reliability and Backoff

- Adapter connect loop uses exponential backoff with configured min/max.
- Send retries are bounded (`resilience.max_send_attempts`).
- Startup replay grace window suppresses stale events immediately after boot.
- Healthcheck validates config load + SQLite liveness.

## Security Boundaries and Risks

### Trust Boundaries

- Signal CLI daemon endpoint (`signal.rpc_url`)
- Meshtastic transport endpoint (radio or MQTT broker)
- Local SQLite state
- Signal group members (human operators and admins)

### Current Protections

- Strict config validation
- Message size limits and sanitization
- Loop prevention and dedupe
- Rate limiting
- Explicit allowlist and admin ACLs
- Optional moderation gate before mesh transmit
- Optional auth token and TLS controls for Signal HTTP client

### Operational Risks

- `signal-cli` is unofficial and can break with upstream changes.
- Linked-device model grants broad account visibility; use dedicated Signal account for production.
- Misconfigured MQTT PSKs result in high encrypted-drop rates and no readable inbound traffic.
- Public broker credentials/topics can change and break connectivity.

## Deployment Shape

Typical Docker deployment:

- `msg-signal-cli` container: Signal daemon + account state volume
- `meshtastic-signal-gateway` container: router/adapters/moderation/metrics
- bind-mounted config and persistent data directory for SQLite

See `docs/operations.md` for exact run commands and troubleshooting flow.
