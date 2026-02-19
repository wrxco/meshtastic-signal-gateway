# Signal CLI Setup (Detailed)

This runbook focuses on reliable `signal-cli` setup for this gateway, including common failure modes.

## Use the Correct Image and Storage Path

Use this image:

- `registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest`

Use this data mount path with that image:

- host: `./data/signal-cli`
- container: `/var/lib/signal-cli`

Canonical command prefix from repo root:

```bash
docker run --rm -it \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest
```

Important:
- Do not mix storage paths between runs (for example `/root/.local/share/signal-cli` vs `/var/lib/signal-cli`), or your account state appears missing.

## Path A: Dedicated Number (Recommended)

## 1) Register

```bash
docker run --rm -it \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  -a +15555550123 register
```

If prompted for captcha, see the captcha section below.

## 2) Verify code

```bash
docker run --rm -it \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  -a +15555550123 verify 123456
```

## Path B: Link as Secondary Device

Use this if you already have a phone-registered Signal account and want gateway as linked device.

## 1) Generate link URI

```bash
docker run --rm -it \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  link -n "Mesh Gateway"
```

This prints:
- `sgnl://linkdevice?uuid=...&pub_key=...`

## 2) Convert URI to QR (local, no third-party upload)

```bash
URI='sgnl://linkdevice?...'
docker run --rm \
  -e URI="$URI" \
  -v "$(pwd):/work" -w /work \
  python:3.12-slim sh -lc '
pip install --no-cache-dir qrcode[pil] >/dev/null &&
python - <<'"'"'PY'"'"'
import os, qrcode
uri = os.environ["URI"]
img = qrcode.make(uri)
out = "/work/data/link-device-qr.png"
img.save(out)
print(out)
PY'
'
```

Then scan from Signal mobile:
- Signal -> Settings -> Linked devices -> Link new device

Link URIs expire quickly; if scan times out, run `link` again for a new URI.

## Captcha Flow (Registration Path)

If `register` returns:
- `Captcha required for verification, use --captcha CAPTCHA`

Do this:
1. Open <https://signalcaptchas.org/registration/generate.html>
2. Complete captcha
3. Right-click/copy the `Open Signal` link target
4. Use the full URI in `register --captcha '...'`

Example:

```bash
docker run --rm -it \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  -a +15555550123 register --captcha 'signalcaptcha://...registration...'
```

Important:
- Use the full `signalcaptcha://...` URI exactly.
- `challenge` token variants are not valid for `register` in this flow.

## Common Errors and Fixes

## `pull access denied` for old image names

Fix:
- Use `registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest`.

## `Authorization failed (403)` or `Invalid captcha given`

Fix:
- Generate a new captcha.
- Paste the full `signalcaptcha://...registration...` URI.
- Avoid editing/truncating URL text.

## `Rate Limited (429)`

Fix:
- Stop repeated attempts.
- Wait before retrying (Signal-side throttle), then use fresh captcha.

## `No registration verification session active`

Cause:
- `verify` was called without a successful active `register` session.

Fix:
- Run `register` again first, then `verify`.

## Linked-device timeout while scanning QR

Fix:
- Generate a fresh link URI and QR, then scan immediately.

## Validate Account State

If linked/registered successfully, this should return your groups:

```bash
docker run --rm \
  -v "$(pwd)/data/signal-cli:/var/lib/signal-cli" \
  registry.gitlab.com/packaging/signal-cli/signal-cli-native:latest \
  -o json -a +15555550123 listGroups
```

If empty/unexpected:
- confirm account number is correct
- confirm mount path is exactly `/var/lib/signal-cli`
- confirm you are in the correct repo directory

## Get Signal Group ID

`listGroups` output contains objects like:

- `id`: use this for `signal.group_id`
- `name`: human-readable group name

Set `signal.group_id` in `config/config.yaml` to the matching group `id`.

## Start daemon with compose

The project compose runs:

- `signal-cli daemon --http=0.0.0.0:8080 --receive-mode=manual`

With host publishing controlled by `.env`:
- `SIGNAL_HTTP_BIND=127.0.0.1` (recommended)

Check daemon health:

```bash
curl -sS http://127.0.0.1:8080/api/v1/check
```
