#!/usr/bin/env python3
"""LOCAL ONLY credentials for the Arco quickstart.

`init-secrets` generates the HS256 key that signs user tokens and the task
callback token key, once per volume, readable only by the arco-api user.
`mint-token` signs a short-lived user token for the query engines.

Nothing here is a production identity provider. The keys are random per
install and never leave the local Docker volumes. To delete them, run
`docker compose --profile '*' down --volumes`. Uses only the Python standard library.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import sys
import time
from pathlib import Path

SECRETS_DIR = Path(os.environ.get("ARCO_SECRETS_DIR", "/run/arco-secrets"))
TOKEN_DIR = Path(os.environ.get("ARCO_TOKEN_DIR", "/run/arco-token"))
JWT_KEY = "jwt-hs256.key"
TASK_TOKEN_KEY = "task-token.key"
TOKEN_FILE = "arco.jwt"

# The distroless arco-api image runs as this uid and gid.
ARCO_API_UID = 65532
ARCO_API_GID = 65532


def required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(f"{name} is required")
    return value


def write_file_atomically(path: Path, content: str, mode: int, owner: tuple[int, int] | None = None) -> None:
    """Writes `content` to `path` through a temporary file that has `mode` from
    the moment it exists, so no other user can ever read a partial or
    differently permissioned copy, then renames it into place.
    """
    tmp = path.with_suffix(".tmp")
    # A temporary file left by an interrupted run is never reused.
    tmp.unlink(missing_ok=True)
    old_umask = os.umask(0o077)
    try:
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode & 0o700)
    finally:
        os.umask(old_umask)
    try:
        with os.fdopen(fd, "w", encoding="ascii") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        if owner is not None:
            os.chown(tmp, *owner)
        # Widen to the final mode only after the content and owner are final.
        os.chmod(tmp, mode)
        tmp.replace(path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def init_secrets() -> None:
    SECRETS_DIR.mkdir(parents=True, exist_ok=True)
    for name in (JWT_KEY, TASK_TOKEN_KEY):
        path = SECRETS_DIR / name
        if path.exists():
            print("keeping existing quickstart key")
            continue
        # 48 random bytes, URL-safe base64: 64 characters, above the 32-byte
        # minimum arco-api enforces for task token keys. Owned by the arco-api
        # user and readable by it alone.
        write_file_atomically(
            path,
            secrets.token_urlsafe(48) + "\n",
            0o400,
            owner=(ARCO_API_UID, ARCO_API_GID),
        )
        print("generated quickstart key")


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def mint_token() -> None:
    key = (SECRETS_DIR / JWT_KEY).read_text(encoding="ascii").strip()
    if not key:
        raise SystemExit(f"{SECRETS_DIR / JWT_KEY} is empty")
    ttl = int(os.environ.get("ARCO_TOKEN_TTL_SECONDS", "3600"))
    if not 60 <= ttl <= 3600:
        raise SystemExit("ARCO_TOKEN_TTL_SECONDS must be between 60 and 3600")
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    claims = {
        "iss": required_env("ARCO_JWT_ISSUER"),
        "aud": required_env("ARCO_JWT_AUDIENCE"),
        "sub": required_env("ARCO_QUICKSTART_USER"),
        "tenant": required_env("ARCO_QUICKSTART_TENANT"),
        "workspace": required_env("ARCO_QUICKSTART_WORKSPACE"),
        "iat": now,
        "nbf": now - 5,
        "exp": now + ttl,
    }
    signing_input = ".".join(
        b64url(json.dumps(part, separators=(",", ":"), sort_keys=True).encode("utf-8"))
        for part in (header, claims)
    )
    signature = hmac.new(key.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256)
    token = f"{signing_input}.{b64url(signature.digest())}"

    TOKEN_DIR.mkdir(parents=True, exist_ok=True)
    # Engines run as their own image users, so the finished token is
    # world-readable inside its volume. The signing key never leaves the
    # secrets volume.
    write_file_atomically(TOKEN_DIR / TOKEN_FILE, token + "\n", 0o444)
    print(
        f"minted a token for {claims['sub']} in tenant {claims['tenant']}, "
        f"workspace {claims['workspace']}; it expires in {ttl} seconds"
    )


def main(argv: list[str]) -> None:
    commands = {"init-secrets": init_secrets, "mint-token": mint_token}
    if len(argv) != 2 or argv[1] not in commands:
        raise SystemExit(f"usage: {argv[0]} {{{'|'.join(commands)}}}")
    commands[argv[1]]()


if __name__ == "__main__":
    main(sys.argv)
