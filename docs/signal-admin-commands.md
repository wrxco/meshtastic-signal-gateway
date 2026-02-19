# Signal Admin Commands

This gateway can be managed from inside the configured Signal group.

## Rules

- Commands start with `/gw`.
- Only members in the admin set can run commands.
- Admin commands are handled locally by the gateway and are not relayed to Meshtastic.

Admin set comes from:
- Static config: `policy.signal_admin_members`
- Dynamic entries added with `/gw admin add ...`

## Common Bootstrap Flow

1. Seed at least one admin in config:

```yaml
policy:
  signal_admin_members:
    - "+15555550123"
    - "11111111-1111-1111-1111-111111111111"
```

2. In Signal group:

```text
/gw members list
/gw admin add 2
/gw allowlist add 2
```

3. Verify state:

```text
/gw admin list
/gw allowlist list
/gw mqtt show
/gw relay show
```

## Command Reference

### `/gw help`

Shows top-level command categories.

### `/gw members ...`

- `/gw members list`

Returns group members in index order:

```text
- [1] uuid=... number=+15551234567
- [2] uuid=... number=<hidden>
```

Use index shorthand with `add` commands:
- `/gw admin add 2`
- `/gw allowlist add 2`

`<hidden>` is expected when Signal does not expose a number (for example sealed sender contexts).

### `/gw admin ...`

- `/gw admin list`
- `/gw admin add <member_id|index>`
- `/gw admin remove <member_id>`

Notes:
- `member_id` can be E.164 number or UUID.
- Config-managed admins cannot be removed from chat commands.
- Last remaining admin cannot be removed.

### `/gw allowlist ...`

- `/gw allowlist list`
- `/gw allowlist add <member_id|index>`
- `/gw allowlist remove <member_id>`

Notes:
- Config-managed allowlist entries cannot be removed from chat commands.
- Dynamic allowlist entries are stored in SQLite and persist across restarts.

### `/gw mqtt ...`

- `/gw mqtt show`
- `/gw mqtt set <server|port|path|channel|psk|psks> <value>`
- `/gw mqtt clear <server|port|path|channel|psk|psks>`

Examples:

```text
/gw mqtt set server mqtt.meshtastic.org
/gw mqtt set port 1883
/gw mqtt set path msh/US
/gw mqtt set channel LongFast
/gw mqtt set psks default
/gw mqtt set psks default,simple12
/gw mqtt clear psks
```

Notes:
- `psk` and `psks` target the same setting (`meshtastic.mqtt_psks`).
- After MQTT changes, run `/gw gateway restart` to apply.

### `/gw relay ...`

- `/gw relay show`
- `/gw relay set signal-prefix <on|off>`
- `/gw relay clear signal-prefix`

Notes:
- This controls whether Signal->mesh gets `[signal] <name>:` prefix.
- Relay setting applies immediately.

### `/gw gateway restart`

Requests gateway process restart. Intended for applying MQTT runtime overrides.

Notes:
- Subject to cooldown via `policy.admin_restart_cooldown_seconds`.

## Data Persistence

Dynamic command state is persisted in SQLite:
- `signal_allowlist`
- `signal_admins`
- `runtime_settings`

Static config entries remain source-of-truth for config-managed members.
