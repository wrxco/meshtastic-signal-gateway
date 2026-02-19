# Configuration Reference

Gateway configuration lives in `config/config.yaml`.

Defaults are defined in `app/core/config.py`.

## Top-Level

| Key | Default | Description |
| --- | --- | --- |
| `mode` | `conservative` | Routing mode: `conservative` (approval oriented) or `automatic` (immediate relay if policy allows). |

## `meshtastic.*`

| Key | Default | Description |
| --- | --- | --- |
| `transport` | `tcp` | `tcp`, `serial`, or `mqtt`. |
| `host` | `127.0.0.1` | Meshtastic TCP host when `transport=tcp`. |
| `port` | `4403` | Meshtastic TCP port when `transport=tcp`. |
| `serial_port` | `null` | Serial device path when `transport=serial`. |
| `baudrate` | `115200` | Serial baudrate when `transport=serial`. |
| `channel_id` | `0` | Local radio channel index for non-MQTT mode. |
| `mqtt_host` | `mqtt.meshtastic.org` | MQTT broker host. |
| `mqtt_port` | `1883` | MQTT broker port. |
| `mqtt_username` | `""` | MQTT username. |
| `mqtt_password` | `""` | MQTT password. |
| `mqtt_use_tls` | `false` | Enable TLS for MQTT broker connection. |
| `mqtt_insecure_tls` | `false` | Skip strict TLS verification when `mqtt_use_tls=true`. |
| `mqtt_keepalive_seconds` | `60` | MQTT keepalive interval (seconds). |
| `mqtt_root_topic` | `msh/US` | MQTT topic root. |
| `mqtt_channel_global_id` | `LongFast` | Meshtastic MQTT channel global ID. |
| `mqtt_gateway_id` | `!00000000` | Gateway node ID to stamp on outbound MQTT envelopes. |
| `mqtt_qos` | `1` | MQTT QoS for subscribe/publish (`0`, `1`, `2`). |
| `mqtt_psks` | `["default"]` | Ordered PSK list. First key is used for outbound encryption. |
| `prepend_signal_sender` | `true` | If true, Signal->mesh text is prefixed as `[signal] <name>: <body>`. |

### PSK formats (`meshtastic.mqtt_psks`)

Accepted values:
- `default` or `public`
- `none`
- `simpleN` (example: `simple12`)
- Hex (`0x...`, plain hex, or colon/dash separated)
- Base64 (`base64:...` or plain base64)

Examples:

```yaml
meshtastic:
  mqtt_psks: ["default"]
```

```yaml
meshtastic:
  mqtt_psks: ["none", "default"]
```

## `signal.*`

| Key | Default | Description |
| --- | --- | --- |
| `rpc_url` | `http://signal-cli:8080/api/v1/rpc` | signal-cli JSON-RPC endpoint. |
| `account_number` | `""` | Account number used by gateway. Required. |
| `group_id` | `""` | Target Signal group ID (base64). Required. |
| `auth_token` | `""` | Optional bearer token for Signal RPC/SSE. |
| `verify_tls` | `true` | Verify HTTPS certificate for Signal endpoint. |
| `ca_bundle_path` | `null` | Optional CA bundle path for HTTPS endpoint. |
| `connect_timeout_seconds` | `10` | HTTP connect timeout. |
| `stream_timeout_seconds` | `65` | SSE read timeout. |

## `policy.*`

| Key | Default | Description |
| --- | --- | --- |
| `mesh_to_signal` | `true` | Allow mesh->Signal forwarding. |
| `signal_to_mesh` | `true` | Allow Signal->mesh forwarding. |
| `allowed_signal_members` | `[]` | Static Signal sender allowlist (E.164 and/or UUID). |
| `signal_admin_members` | `[]` | Static Signal admin set for `/gw ...` commands. |
| `max_messages_per_minute` | `20` | Per-sender rate limit. |
| `max_tracked_senders` | `5000` | Max sender keys retained by in-memory rate limiter before oldest-key eviction. |
| `admin_restart_cooldown_seconds` | `120` | Cooldown for `/gw gateway restart` to limit restart-spam. |
| `quiet_hours_local` | `""` | Optional local window `HH:MM-HH:MM` to suppress routing. |

## `moderation.*`

| Key | Default | Description |
| --- | --- | --- |
| `require_approval_for_signal_to_mesh` | `true` | In conservative mode, queue Signal->mesh messages for approval. |
| `require_approval_for_mesh_to_signal` | `false` | In conservative mode, queue mesh->Signal messages for approval. |
| `auto_approve_allowlisted_signal_members` | `false` | In conservative mode, immediately forward Signal->mesh for allowlisted senders. |

## `storage.*`

| Key | Default | Description |
| --- | --- | --- |
| `sqlite_path` | `/data/gateway.db` | SQLite path for dedupe/moderation/audit/runtime state. |
| `prune_interval_seconds` | `3600` | Background prune job interval for DB retention cleanup. |
| `seen_message_ttl_days` | `7` | Retention window for dedupe table (`seen_messages`). |
| `moderation_history_ttl_days` | `30` | Retention for terminal moderation entries (`dispatched`, `rejected`, `failed`). |
| `audit_log_ttl_days` | `30` | Retention for `audit_log` entries. |

## `resilience.*`

| Key | Default | Description |
| --- | --- | --- |
| `startup_replay_grace_seconds` | `30` | Drops stale inbound events around startup. |
| `initial_backoff_seconds` | `1.0` | Initial reconnect/send retry backoff. |
| `max_backoff_seconds` | `30.0` | Backoff cap for reconnect/send retries. |
| `max_send_attempts` | `3` | Max send attempts before marking failed. |
| `max_signal_message_chars` | `1800` | Max outbound Signal body length. |
| `max_mesh_message_chars` | `180` | Max per-mesh chunk length; long text is split into numbered chunks. |
| `max_inbound_event_chars` | `8192` | Max raw inbound event payload accepted. |
| `max_inbound_message_chars` | `1800` | Max normalized inbound message body accepted. |

## `metrics.*`

| Key | Default | Description |
| --- | --- | --- |
| `enabled` | `true` | Enable embedded Prometheus metrics endpoint. |
| `bind_host` | `0.0.0.0` | Metrics bind host. |
| `bind_port` | `9108` | Metrics bind port. |

Metrics server paths:
- `/metrics` (Prometheus text)
- `/` and `/stats` (human-readable HTML dashboard)

## Docker Host Port Bind Defaults

Docker port publishing defaults are localhost-only via `.env` values:

- `SIGNAL_HTTP_BIND=127.0.0.1`
- `METRICS_HTTP_BIND=127.0.0.1`

Set either to `0.0.0.0` only when needed and protected by host firewall/network controls.

Example for remote stats page exposure:
- set `METRICS_HTTP_BIND=0.0.0.0`
- browse `http://<host-ip>:9108/stats`

## Runtime Overrides

The gateway stores runtime overrides in SQLite when admin commands are used in Signal.

Runtime-managed keys:
- `meshtastic.mqtt_host`
- `meshtastic.mqtt_port`
- `meshtastic.mqtt_root_topic`
- `meshtastic.mqtt_channel_global_id`
- `meshtastic.mqtt_psks`
- `relay.signal_prefix_enabled`

Precedence order:
1. YAML config (`config/config.yaml`)
2. Runtime override from SQLite (`runtime_settings` table)

Notes:
- Use `/gw gateway restart` after MQTT runtime changes.
- Relay prefix changes (`relay.signal_prefix_enabled`) apply immediately and persist.
