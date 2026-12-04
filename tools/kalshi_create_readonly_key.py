"""One-time, explicitly read-scoped key creation. Does not modify the source key."""
import argparse
import json
import os
from pathlib import Path

import requests

from kalshi_auth import Credentials, rest_base


def create(source, destination, name, demo=False):
    credentials = Credentials(source)
    # Reserve the destination BEFORE the API call; never overwrite credentials.
    destination = Path(destination)
    with destination.open("x", encoding="utf-8") as output:
        os.chmod(destination, 0o600)
        path = "/trade-api/v2/api_keys/generate"
        try:
            # No automatic POST retries: a lost response may already have created a key.
            response = requests.post(rest_base(demo) + path,
                                     headers=credentials.headers("POST", path),
                                     json={"name": name, "key_type": "ed25519", "scopes": ["read"]}, timeout=30)
            if response.status_code != 201:
                raise RuntimeError(f"Key creation returned HTTP {response.status_code}; source key needs full write permission")
            result = response.json()
            key_id, private_key = result["api_key_id"], result["private_key"]
            # json.dumps produces a dotenv-compatible double-quoted value with escaped newlines.
            output.write(f"KALSHI_API_KEY_ID={key_id}\nKALSHI_PRIVATE_KEY={json.dumps(private_key)}\n")
            output.flush()
            os.fsync(output.fileno())
        except BaseException:
            # Keep the reserved file: an uncertain remote result must not invite a blind retry.
            raise
    return destination.resolve()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-env", default=".env.kalshi.bootstrap")
    parser.add_argument("--output-env", default=".env.kalshi.readonly")
    parser.add_argument("--name", default="SSP orderbook recorder read-only")
    parser.add_argument("--demo", action="store_true")
    args = parser.parse_args()
    path = create(args.source_env, args.output_env, args.name, args.demo)
    print(f"Read-only credentials saved to {path}. Source key unchanged.")


if __name__ == "__main__":
    main()
