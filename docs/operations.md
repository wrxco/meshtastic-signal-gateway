# Operations Runbook

## First Boot Checklist

1. Create config and env files.

```bash
cp .env.example .env
cp config/config.example.yaml config/config.yaml
```

Default `.env` publishes Signal and metrics ports on localhost only:

- `SIGNAL_HTTP_BIND=127.0.0.1`
- `METRICS_HTTP_BIND=127.0.0.1`

If you change either to `0.0.0.0`, ensure host/network firewall restrictions are in place.

2. Prepare data directories.

```bash
mkdir -p data/signal-cli data/gateway
chmod 0777 data/signal-cli
```

3. Register or link Signal account.

Dedicated number registration:

```bash
docker run --rm -it \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  -a +15555550123 register
```

If registration requests captcha:
- Solve at <https://signalcaptchas.org/registration/generate.html>
- Copy the full `signalcaptcha://...registration...` URI from the "Open Signal" link
- Retry with `register --captcha '<FULL_URI>'`

Alternative link-device flow:

```bash
docker run --rm -it \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  link -n "Mesh Gateway"
```

For full Signal CLI setup details (captcha handling, link QR generation, rate-limit errors, storage-path pitfalls), see:

- `docs/signal-cli-setup.md`

4. Resolve Signal group ID.

```bash
docker run --rm \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  -o json -a +15555550123 listGroups
```

5. Start gateway.

```bash
docker compose up -d --build
```

## Day-2 Commands

Start/upgrade stack:

```bash
docker compose up -d --build
```

Stop stack:

```bash
docker compose down
```

Tail gateway logs:

```bash
docker logs -f meshtastic-signal-gateway
```

Tail signal-cli logs:

```bash
docker logs -f msg-signal-cli
```

## Moderation Operations

List pending queue:

```bash
docker exec -it meshtastic-signal-gateway \
  python -m app.admin_cli --config /srv/gateway/config/config.yaml pending
```

Approve/reject:

```bash
docker exec -it meshtastic-signal-gateway \
  python -m app.admin_cli --config /srv/gateway/config/config.yaml approve <id>

docker exec -it meshtastic-signal-gateway \
  python -m app.admin_cli --config /srv/gateway/config/config.yaml reject <id>
```

List by status:

```bash
docker exec -it meshtastic-signal-gateway \
  python -m app.admin_cli --config /srv/gateway/config/config.yaml status dispatched
```

## Metrics and Health

Metrics endpoint:

```bash
curl -sS http://127.0.0.1:9108/metrics
```

Human dashboard:
- `http://127.0.0.1:9108/` or `http://127.0.0.1:9108/stats`

To expose stats externally, set `METRICS_HTTP_BIND=0.0.0.0` in `.env` and restart compose.

Container health:

```bash
docker inspect --format '{{json .State.Health}}' meshtastic-signal-gateway
```

Useful metric families:
- `gateway_up`
- `gateway_adapter_up{adapter="signal|meshtastic"}`
- `gateway_messages_in_total{source="signal|mesh"}`
- `gateway_route_results_total{status="..."}`
- `gateway_adapter_dropped_total{adapter="...",reason="..."}`

## Public MQTT Interop Mode

Use this when no local Meshtastic radio is attached:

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
```

Notes:
- Inbound encrypted traffic is only readable if your `mqtt_psks` includes the correct key.
- Outbound uses the first PSK in `mqtt_psks`.
- Signal->mesh long messages are chunked by `resilience.max_mesh_message_chars`.

## Troubleshooting

### MQTT connect failed `rc=134`

Usually broker auth/topic mismatch.

Checks:
- Verify `meshtastic.mqtt_username` and `meshtastic.mqtt_password`
- Verify `meshtastic.mqtt_root_topic` and channel
- If runtime overrides exist, run `/gw mqtt show`
- Apply intended settings with `/gw gateway restart`
- Restart command is rate-limited by `policy.admin_restart_cooldown_seconds`

### Signal registration errors

- `Captcha required`: use full `signalcaptcha://...registration...` URI in `register --captcha`.
- `Rate Limited (429)`: wait and retry later with a fresh captcha.
- `No registration verification session active`: registration did not complete; start `register` again.

### Signal messages not forwarding

Checks:
- Confirm sender is in allowlist (or auto-approval disabled means message will queue).
- Check pending queue (`app.admin_cli pending`).
- Confirm sender/admin IDs are UUID or E.164 values matching actual inbound sender IDs.
- Verify `policy.signal_to_mesh=true`.

### Mostly dropped Meshtastic packets

`gateway_adapter_dropped_total{adapter="meshtastic",reason="encrypted_or_unsupported"}` increasing means packets are seen but cannot be decrypted.

Action:
- Add matching PSK in `meshtastic.mqtt_psks`.
- Keep `default` if interoperating with public default channel traffic.

### Backup and Restore

Persist and back up:
- `data/signal-cli/` (Signal device/account state)
- `data/gateway/gateway.db` (moderation queue, allowlist/admin runtime state)

Restore by replacing those directories before starting containers.
