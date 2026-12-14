#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.12"
# dependencies = ["cryptography>=43"]
# ///
"""Generate local secrets into infra/secrets/ (idempotent; use --force to regenerate).

Files:
  jwt_key_1.pem, jwt_key_2.pem      RSA-2048 private keys (RS256 signing, JWKS rotation)
  jwt_kek                           Fernet key that encrypts signing keys in the identity DB
  payments_hmac.key                 shared HMAC-SHA256 key for payment callbacks
  db_<svc>_password                 Postgres role passwords (+ db_postgres_password superuser)
  rabbit_<svc>_password             RabbitMQ passwords (+ rabbit_admin_password)
  rabbitmq_definitions.json         RabbitMQ definitions with salted SHA-256 password hashes
  client_<name>_secret              service-to-service OAuth client secrets
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import secrets
from pathlib import Path

from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

SECRETS_DIR = Path(__file__).resolve().parent.parent / "infra" / "secrets"
DB_SERVICES = ["identity", "catalog", "orders", "payments", "notifications"]
MQ_SERVICES = ["gateway", "identity", "catalog", "orders", "payments", "notifications"]
CLIENTS = ["gateway", "orders", "payments", "notifications", "catalog", "ops"]


def rabbit_hash(password: str) -> str:
    """RabbitMQ rabbit_password_hashing_sha256: base64(salt(4) + sha256(salt + password))."""
    salt = os.urandom(4)
    return base64.b64encode(salt + hashlib.sha256(salt + password.encode()).digest()).decode()


def write(name: str, content: str | bytes, force: bool) -> bool:
    path = SECRETS_DIR / name
    if path.exists() and not force:
        return False
    data = content.encode() if isinstance(content, str) else content
    path.write_bytes(data)
    # 0644 is acceptable ONLY because the parent dir infra/secrets/ is 0700 (see main()),
    # which blocks other host users. Compose file-based secrets are plain bind mounts
    # (uid/gid/mode are ignored outside swarm) and containers run as differing non-root
    # uids, so files must be readable; the Docker daemon runs as root and can traverse 0700.
    path.chmod(0o644)
    return True


def read(name: str) -> str:
    return (SECRETS_DIR / name).read_text().strip()


def rsa_pem() -> bytes:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )


def token() -> str:
    return secrets.token_urlsafe(32)


# Consumer topology, pre-declared at broker start. Services only declare passively.
# One entry per CONSUMING service: the patterns bound to its `<svc>.events` queue.
# A consumer subscribes to a producer's WHOLE stream (wildcard): per-aggregate ordering
# counts every event the producer emits, so a partial subscription would leave gaps.
# Events without a handler are ignored in order by the consumer.
# Extend this mapping when a service starts consuming; every consumer also gets its
# retry queues and DLQ below.
CONSUMER_BINDINGS: dict[str, list[str]] = {
    "orders": ["reservation.#"],
    "notifications": ["order.#", "payment.#"],
}
# "DLQ after 5 failed attempts": 4 retries with backoff 1, 2, 4, 8 s. `<svc>.retry.<n>`
# holds a message for RETRY_TTLS_MS[n-1] and then dead-letters it via shopflow.retry back
# to `<svc>.events` only; the 5th failure goes to `<svc>.dlq`.
RETRY_TTLS_MS = [1000 * 2 ** (n - 1) for n in range(1, 5)]


def _queue(name: str, arguments: dict[str, object]) -> dict[str, object]:
    return {
        "name": name,
        "vhost": "/",
        "durable": True,
        "auto_delete": False,
        "arguments": arguments,
    }


def _binding(source: str, destination: str, key: str) -> dict[str, object]:
    return {
        "source": source,
        "vhost": "/",
        "destination": destination,
        "destination_type": "queue",
        "routing_key": key,
        "arguments": {},
    }


def consumer_topology() -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Queues and bindings for every consuming service."""
    queues: list[dict[str, object]] = []
    bindings: list[dict[str, object]] = []
    for svc, keys in CONSUMER_BINDINGS.items():
        events = f"{svc}.events"
        queues.append(_queue(events, {"x-single-active-consumer": True}))
        bindings += [_binding("shopflow.events", events, key) for key in keys]
        for n, ttl in enumerate(RETRY_TTLS_MS, start=1):
            retry = f"{svc}.retry.{n}"
            queues.append(
                _queue(
                    retry,
                    {
                        "x-message-ttl": ttl,
                        "x-dead-letter-exchange": "shopflow.retry",
                        "x-dead-letter-routing-key": events,
                    },
                )
            )
            bindings.append(_binding("shopflow.retry", retry, retry))
        queues.append(_queue(f"{svc}.dlq", {}))
        bindings.append(_binding("shopflow.retry", f"{svc}.dlq", f"{svc}.dlq"))
        # An expired retry returns ONLY to this service's queue, never to other subscribers.
        bindings.append(_binding("shopflow.retry", events, events))
    return queues, bindings


def definitions() -> dict:
    perms = []
    topic_perms = []
    users = []
    for svc in MQ_SERVICES:
        users.append(
            {
                "name": svc,
                "password_hash": rabbit_hash(read(f"rabbit_{svc}_password")),
                "hashing_algorithm": "rabbit_password_hashing_sha256",
                "tags": "",
            }
        )
        own = rf"{svc}\..*"
        exch = r"shopflow\.(events|retry)"
        perms.append(
            {
                "user": svc,
                "vhost": "/",
                "configure": rf"^{own}$",
                # write: own queues + publish to shopflow exchanges
                "write": rf"^({own}|{exch})$",
                # read: own queues + exchanges (binding a queue needs read on the exchange)
                "read": rf"^({own}|{exch})$",
            }
        )
        topic_perms.append(
            {
                "user": svc,
                "vhost": "/",
                "exchange": "shopflow.events",
                # only payments may publish payment.* routing keys
                "write": ".*" if svc == "payments" else r"^(?!payment\.).*$",
                "read": ".*",
            }
        )
        topic_perms.append(
            {
                "user": svc,
                "vhost": "/",
                "exchange": "shopflow.retry",
                # retries/DLQ/replays only into the service's own queues
                "write": rf"^{svc}\..*$",
                "read": ".*",
            }
        )
    users.append(
        {
            "name": "admin",
            "password_hash": rabbit_hash(read("rabbit_admin_password")),
            "hashing_algorithm": "rabbit_password_hashing_sha256",
            "tags": "administrator",
        }
    )
    perms.append({"user": "admin", "vhost": "/", "configure": ".*", "write": ".*", "read": ".*"})
    queues, bindings = consumer_topology()
    return {
        "rabbit_version": "3.13.0",
        "users": users,
        "vhosts": [{"name": "/"}],
        "permissions": perms,
        "topic_permissions": topic_perms,
        "parameters": [],
        "global_parameters": [],
        "policies": [],
        "queues": queues,
        "bindings": bindings,
        "exchanges": [
            {
                "name": "shopflow.events",
                "vhost": "/",
                "type": "topic",
                "durable": True,
                "auto_delete": False,
                "internal": False,
                "arguments": {},
            },
            {
                # Retry/DLQ exchange (topic, so per-service topic permissions apply): routes
                # to <svc>.retry.<n> and <svc>.dlq; expired retries come back through it to
                # <svc>.events only.
                "name": "shopflow.retry",
                "vhost": "/",
                "type": "topic",
                "durable": True,
                "auto_delete": False,
                "internal": False,
                "arguments": {},
            },
        ],
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true", help="regenerate existing secrets")
    force = ap.parse_args().force
    SECRETS_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    SECRETS_DIR.chmod(0o700)  # also tightens a pre-existing dir
    created: list[str] = []

    def put(name: str, content: str | bytes) -> None:
        if write(name, content, force):
            created.append(name)

    for n in (1, 2):
        put(f"jwt_key_{n}.pem", rsa_pem())
    put("jwt_kek", Fernet.generate_key().decode())  # never regenerated unless --force
    put("payments_hmac.key", secrets.token_hex(32))
    put("db_postgres_password", token())
    for svc in DB_SERVICES:
        put(f"db_{svc}_password", token())
    for svc in [*MQ_SERVICES, "admin"]:
        put(f"rabbit_{svc}_password", token())
    for c in CLIENTS:
        put(f"client_{c}_secret", token())
    # Always rebuild definitions so hashes match the current passwords.
    write("rabbitmq_definitions.json", json.dumps(definitions(), indent=2), True)
    print(f"secrets dir: {SECRETS_DIR}")
    print(f"created {len(created)} new file(s); definitions refreshed")


if __name__ == "__main__":
    main()
