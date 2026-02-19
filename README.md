# meshtastic-signal-gateway

Self-hosted bridge between a Meshtastic channel and a Signal group.

## Important Constraints

- Signal has no official bot API; this project relies on `signal-cli`.
- A linked Signal device has account-level access. Use a dedicated Signal account/number for production.
- `signal-cli` compatibility can drift as Signal server behavior changes; keep images updated.

## Docs

- Configuration reference: `docs/configuration.md`
- Signal CLI setup deep dive (captcha/link/QR/troubleshooting): `docs/signal-cli-setup.md`
- Signal admin command reference: `docs/signal-admin-commands.md`
- Operations runbook (boot, health, moderation, troubleshooting): `docs/operations.md`
- Publishing runbook (GitHub + GHCR): `docs/publishing.md`
- Architecture (components, flows, persistence, security model): `docs/architecture.md`

## Repository Layout

```text
app/
  adapters/        # Meshtastic + Signal clients
  core/            # config, policy, routing, rate limit, metrics, moderation
  storage/         # sqlite persistence (dedupe, moderation, runtime settings)
  api/             # moderation admin helpers
config/
  config.example.yaml
docs/
tests/
```

## Prerequisites

- Docker and Docker Compose
- Meshtastic connectivity via one of:
  - local radio over TCP/serial, or
  - Meshtastic MQTT broker access
- A Signal account for the gateway (dedicated account recommended)

## Quick Start

1. Initialize files.

```bash
cp .env.example .env
cp config/config.example.yaml config/config.yaml
```

`.env` defaults to localhost-only host port publishing for Signal and metrics.
Only switch bind values to `0.0.0.0` behind firewall/network controls.

2. Prepare data directories.

```bash
mkdir -p data/signal-cli data/gateway
chmod 0777 data/signal-cli
```

3. Register or link Signal account (see full steps in `docs/operations.md`).

4. Resolve Signal group ID and set in config.

```bash
docker run --rm \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  -o json -a +15555550123 listGroups
```

5. Start stack.

```bash
docker compose up -d --build
```

6. Verify Signal daemon and gateway metrics.

```bash
curl -sS http://localhost:8080/api/v1/check
curl -sS http://localhost:9108/metrics
```

Browser stats dashboard:

- `http://localhost:9108/` (same as `/stats`)

## Modes and Moderation

- `conservative` (default): policy may queue messages for approval.
- `automatic`: policy-allowed traffic is relayed immediately.

Moderation CLI:

```bash
python -m app.admin_cli --config config/config.yaml pending
python -m app.admin_cli --config config/config.yaml approve <id>
python -m app.admin_cli --config config/config.yaml reject <id>
python -m app.admin_cli --config config/config.yaml status dispatched
```

For in-chat admin management (`/gw ...`), see `docs/signal-admin-commands.md`.

## Public MQTT Mode (No Local Radio)

Example settings in `config/config.yaml`:

```yaml
meshtastic:
  transport: mqtt
  mqtt_host: mqtt.meshtastic.org
  mqtt_port: 1883
  mqtt_username: "meshdev"
  mqtt_password: "large4cats"
  mqtt_root_topic: "msh/US"
  mqtt_channel_global_id: "LongFast"
  mqtt_gateway_id: "!1234abcd"
  mqtt_qos: 1
  mqtt_psks: ["default"]
  prepend_signal_sender: true
```

Notes:
- Inbound encrypted packets are decrypted only when key matches one of `mqtt_psks`.
- Outbound packets use encryption with the first PSK in `mqtt_psks`.
- Signal->mesh long messages are split into numbered chunks (`resilience.max_mesh_message_chars`).

## Local Development

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest
python -m app.main --config config/config.yaml
```

## Healthcheck

```bash
python -m app.healthcheck --config config/config.yaml
```

## Implementation Status

Implemented:
- config loader + validation
- sqlite-backed dedupe/moderation/audit/runtime settings
- policy engine and routing
- Signal send/receive adapter wiring
- Meshtastic TCP/serial + MQTT transports
- MQTT encrypted inbound decrypt + outbound encrypt (`mqtt_psks`)
- long-message chunking for Signal->mesh
- moderation dispatcher + admin CLI
- in-chat Signal admin commands (`/gw ...`) for allowlist/admin/runtime settings
- metrics endpoint (`/metrics`) and container healthcheck
- hardened container defaults (non-root app user, read-only FS, dropped caps)

Not implemented yet:
- authenticated HTTP admin API (current admin surface is CLI + Signal commands)
