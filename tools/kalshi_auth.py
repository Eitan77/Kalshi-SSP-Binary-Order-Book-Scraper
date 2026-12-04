"""Local Kalshi credentials; never print private keys or signed headers."""
import base64
import time
from pathlib import Path

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa
from dotenv import dotenv_values


class Credentials:
    def __init__(self, env_file):
        env_file = Path(env_file).resolve()
        env = dotenv_values(env_file)
        self.key_id = env.get("KALSHI_API_KEY_ID")
        pem = env.get("KALSHI_PRIVATE_KEY")
        if not pem and env.get("KALSHI_PRIVATE_KEY_PATH"):
            path = Path(env["KALSHI_PRIVATE_KEY_PATH"])
            if not path.is_absolute():
                path = env_file.parent / path
            pem = path.read_text(encoding="utf-8")
        if not self.key_id or not pem:
            raise ValueError("Set KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY (or KALSHI_PRIVATE_KEY_PATH) in the env file")
        self.key = serialization.load_pem_private_key(pem.replace("\\n", "\n").encode(), password=None)
        if not isinstance(self.key, (rsa.RSAPrivateKey, ed25519.Ed25519PrivateKey)):
            raise ValueError("Expected an RSA or Ed25519 private key")

    def headers(self, method, path):
        ts = str(time.time_ns() // 1_000_000)
        message = (ts + method.upper() + path.split("?")[0]).encode()
        if isinstance(self.key, ed25519.Ed25519PrivateKey):
            sig = self.key.sign(message)
        else:
            sig = self.key.sign(message, padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32), hashes.SHA256())
        return {"KALSHI-ACCESS-KEY": self.key_id, "KALSHI-ACCESS-TIMESTAMP": ts,
                "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode()}


def rest_base(demo=False):
    return "https://external-api.demo.kalshi.co" if demo else "https://external-api.kalshi.com"


def verify_read_only(credentials, demo=False):
    import requests
    path = "/trade-api/v2/api_keys"
    response = requests.get(rest_base(demo) + path,
                            headers=credentials.headers("GET", path), timeout=20)
    response.raise_for_status()
    key = next((k for k in response.json()["api_keys"]
                if k["api_key_id"] == credentials.key_id), None)
    if key is None or set(key.get("scopes", [])) != {"read"}:
        raise ValueError("Recorder requires a key whose server-reported scopes are exactly ['read']")
