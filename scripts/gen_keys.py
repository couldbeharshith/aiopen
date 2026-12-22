"""Generate the Ed25519 signing keys, the admission-pass secret and the public JWKS.

Usage: uv run scripts/gen_keys.py [--dir secrets] [--rotate]

Existing keys are kept so the script is safe to re-run; --rotate replaces every key.
jwks.json is always rebuilt from the private keys on disk.
"""

import argparse
import base64
import json
import secrets
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

IDENTITY_KID = "blinkut-identity"
SERVICES = ("inventory", "checkout", "catalog", "payment-mock", "notifier", "ops-copilot")
JWKS_FILE = "jwks.json"
ADMISSION_PASS_FILE = "admission-pass.key"
DEFAULT_DIR = Path(__file__).resolve().parent.parent / "secrets"


def signing_key_files() -> dict[str, str]:
    return {IDENTITY_KID: "identity.pem"} | {name: f"service-{name}.pem" for name in SERVICES}


def load_or_create_signing_key(path: Path, rotate: bool) -> tuple[Ed25519PrivateKey, bool]:
    if path.exists() and not rotate:
        key = serialization.load_pem_private_key(path.read_bytes(), password=None)
        if not isinstance(key, Ed25519PrivateKey):
            raise SystemExit(f"{path} is not an Ed25519 private key")
        return key, False
    key = Ed25519PrivateKey.generate()
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    path.write_bytes(pem)
    return key, True


def public_jwk(kid: str, key: Ed25519PrivateKey) -> dict[str, str]:
    raw = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    x = base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
    return {"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": kid, "x": x}


def ensure_admission_pass_secret(path: Path, rotate: bool) -> bool:
    if path.exists() and not rotate:
        return False
    path.write_text(secrets.token_urlsafe(32) + "\n", encoding="ascii", newline="\n")
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate Blinkut signing keys and JWKS.")
    parser.add_argument("--dir", type=Path, default=DEFAULT_DIR, help="output directory")
    parser.add_argument("--rotate", action="store_true", help="replace existing keys")
    args = parser.parse_args()
    out_dir: Path = args.dir
    rotate: bool = args.rotate

    out_dir.mkdir(mode=0o700, parents=True, exist_ok=True)

    jwks_keys: list[dict[str, str]] = []
    for kid, filename in signing_key_files().items():
        key, created = load_or_create_signing_key(out_dir / filename, rotate)
        jwks_keys.append(public_jwk(kid, key))
        print(f"{'created' if created else 'kept   '} {filename} (kid={kid})")

    created = ensure_admission_pass_secret(out_dir / ADMISSION_PASS_FILE, rotate)
    print(f"{'created' if created else 'kept   '} {ADMISSION_PASS_FILE}")

    jwks = json.dumps({"keys": jwks_keys}, indent=2) + "\n"
    (out_dir / JWKS_FILE).write_text(jwks, encoding="utf-8", newline="\n")
    print(f"wrote   {JWKS_FILE} ({len(jwks_keys)} public keys) in {out_dir}")


if __name__ == "__main__":
    main()
