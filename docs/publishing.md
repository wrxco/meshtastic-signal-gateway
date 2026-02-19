# Publishing Runbook (GitHub + GHCR)

This guide gets the project from local folder to:
- GitHub repository
- automated Docker image publishing to GHCR (`ghcr.io`)

## 1) Sensitive Data Scrub Checklist

Before first commit, verify local runtime secrets are not tracked:

- `.env` (contains your real Signal account number)
- `config/config.yaml` (contains real group/account IDs)
- `data/` (contains Signal account state, DB, QR artifacts)

They are intentionally ignored by `.gitignore`.

Quick checks:

```bash
cd /Users/brian/Documents/GitHub/meshtastic-signal-gateway

git check-ignore -v .env config/config.yaml data/signal-cli data/gateway || true
```

Scan repository content for accidental PII/secrets (excluding ignored runtime dirs):

```bash
cd /Users/brian/Documents/GitHub/meshtastic-signal-gateway
rg -n --hidden \
  --glob '!data/**' \
  --glob '!.venv/**' \
  --glob '!.pytest_cache/**' \
  --glob '!__pycache__/**' \
  '(\+1[0-9]{10}|signalcaptcha://|sgnl://linkdevice|BEGIN [A-Z ]*PRIVATE KEY|AKIA[0-9A-Z]{16})' .
```

If anything sensitive appears in tracked files, replace with placeholders before commit.

## 2) Initialize Git Repo

If not already a git repo:

```bash
cd /Users/brian/Documents/GitHub/meshtastic-signal-gateway
git init -b main
git add .
git status
```

Confirm ignored runtime files are not staged.

Then commit:

```bash
git commit -m "Initial release: meshtastic-signal-gateway"
```

## 3) Create GitHub Repository and Push

Using GitHub CLI:

```bash
cd /Users/brian/Documents/GitHub/meshtastic-signal-gateway
gh auth status
gh repo create meshtastic-signal-gateway --private --source=. --remote=origin --push
```

Switch `--private` to `--public` when ready.

## 4) Docker Package Publishing (GHCR)

This repo already includes:

- `.github/workflows/docker-publish.yml`

Behavior:
- push to `main` publishes `latest`, branch, and sha tags
- push a `v*` tag publishes versioned tag(s)

Image namespace:

- `ghcr.io/<github-owner>/<repo-name>`

For this repo name:

- `ghcr.io/<github-owner>/meshtastic-signal-gateway`

## 5) Trigger First Package Publish

After pushing `main`, check Actions tab for:
- `CI`
- `Publish Docker Image`

For a versioned release:

```bash
git tag v0.1.0
git push origin v0.1.0
```

## 6) Verify Published Image

```bash
docker pull ghcr.io/<github-owner>/meshtastic-signal-gateway:latest
docker run --rm ghcr.io/<github-owner>/meshtastic-signal-gateway:latest --help
```

## 7) If You Ever Commit Secrets by Mistake

If sensitive files are committed, rotate credentials and rewrite history before public release.

Recommended tool:
- `git filter-repo`

Then force-push rewritten history and invalidate exposed credentials.
