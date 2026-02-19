from __future__ import annotations

import argparse
import sqlite3
import sys

from app.core.config import load_config


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gateway healthcheck")
    parser.add_argument(
        "--config",
        default="/srv/gateway/config/config.yaml",
        help="Path to gateway config YAML",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    try:
        config = load_config(args.config)
        conn = sqlite3.connect(config.storage.sqlite_path)
        conn.execute("SELECT 1")
        conn.close()
    except Exception as exc:
        print(f"unhealthy: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc

    print("healthy")


if __name__ == "__main__":
    main()
