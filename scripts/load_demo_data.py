#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.27"]
# ///
"""Seed demo data into the running compose stack. Idempotent: safe to run any number of times.

Every piece goes through the service that owns it, never through another service's DB:

  catalog   warehouses, products, stock: `python -m catalog.seed_demo` run INSIDE the
            catalog-api container (catalog has no public write API for its catalogue; the
            CLI uses catalog's own DB role). Existing rows are never overwritten.
  identity  the demo user: POST /auth/register through the gateway (409 means it already
            exists), then POST /auth/login to prove the credentials work.
  checks    the demo user can read the seeded products through the gateway, and the `ops`
            OAuth client gets its admin scopes from identity (used by e2e/runbook tooling).

Usage:
  uv run scripts/load_demo_data.py [--json] [--gateway URL] [--identity URL]
                                   [--email E] [--password P]

--json prints one machine-readable object (ids, stock, demo credentials) for e2e helpers.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parent.parent
SECRETS_DIR = ROOT / "infra" / "secrets"

DEMO_EMAIL = "demo@shopflow.local"
DEMO_PASSWORD = "demo-password-123"  # demo-only credential, printed on purpose
OPS_SCOPES = "admin:dlq admin:saga admin:chaos"


class SeedError(RuntimeError):
    pass


def compose_env(name: str, default: str) -> str:
    """A compose variable from the environment, else from the repo's .env, else the default."""
    if name in os.environ:
        return os.environ[name]
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            key, sep, value = line.partition("=")
            if sep and key.strip() == name:
                return value.strip()
    return default


def seed_catalog() -> dict[str, Any]:
    cmd = ["docker", "compose", "exec", "-T", "catalog-api", "python", "-m", "catalog.seed_demo"]
    proc = subprocess.run(
        [*cmd, "--json"], cwd=ROOT, capture_output=True, text=True, timeout=120, check=False
    )
    if proc.returncode != 0:
        raise SeedError(f"catalog seed failed (exit {proc.returncode}):\n{proc.stderr.strip()}")
    # The last stdout line is the JSON report (anything before it is log output).
    return json.loads(proc.stdout.strip().splitlines()[-1])


def ensure_user(gateway: httpx.Client, email: str, password: str) -> tuple[str, dict[str, Any]]:
    body = {"email": email, "password": password}
    r = gateway.post("/auth/register", json=body)
    if r.status_code == 201:
        status = "created"
    elif r.status_code == 409:
        status = "already existed"
    else:
        raise SeedError(f"register failed: {r.status_code} {r.text}")
    login = gateway.post("/auth/login", json=body)
    if login.status_code != 200:
        raise SeedError(
            f"login as {email} failed: {login.status_code} {login.text} "
            "(an existing user with a different password? pass --email/--password)"
        )
    return status, login.json()


def check_products(gateway: httpx.Client, token: str, ids: list[str]) -> list[dict[str, Any]]:
    r = gateway.get(
        "/products", params={"ids": ",".join(ids)}, headers={"Authorization": f"Bearer {token}"}
    )
    if r.status_code != 200:
        raise SeedError(f"GET /products through the gateway failed: {r.status_code} {r.text}")
    found = r.json()
    if {p["id"] for p in found} != set(ids):
        raise SeedError(f"gateway returned {len(found)} of {len(ids)} seeded products")
    return found


def check_ops_client(identity_url: str) -> str:
    secret_file = SECRETS_DIR / "client_ops_secret"
    if not secret_file.exists():
        raise SeedError(f"{secret_file} missing: run `uv run scripts/gen_keys.py`")
    r = httpx.post(
        f"{identity_url}/oauth/token",
        data={
            "grant_type": "client_credentials",
            "client_id": "ops",
            "client_secret": secret_file.read_text().strip(),
            "scope": OPS_SCOPES,
        },
        timeout=10,
    )
    if r.status_code != 200:
        raise SeedError(f"ops client token failed: {r.status_code} {r.text}")
    return str(r.json()["scope"])


def print_summary(catalog: dict[str, Any], user: dict[str, Any], ops_scopes: str) -> None:
    print("Warehouses:")
    for w in catalog["warehouses"]:
        print(f"  {w['name']:<8} {w['id']}  ({w['lat']}, {w['lon']})")
    print("Products:")
    for p in catalog["products"]:
        print(f"  {p['sku']:<14} {p['id']}  {p['price_cents'] / 100:>8.2f}  {p['name']}")
    print("Stock (available / reserved):")
    for s in catalog["stock"]:
        print(f"  {s['sku']:<14} {s['warehouse']:<8} {s['available']:>5} / {s['reserved']}")
    print(f"Demo user: {user['email']} / {user['password']}  ({user['status']})")
    print(f"  access token (expires in {user['expires_in']} s): {user['access_token'][:24]}...")
    print(f"Ops client: scopes granted: {ops_scopes}")


def main() -> int:
    gateway_port = compose_env("SHOPFLOW_GATEWAY_PORT", "8000")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--gateway", default=f"http://127.0.0.1:{gateway_port}")
    ap.add_argument("--identity", default="http://127.0.0.1:8001", help="identity debug port")
    ap.add_argument("--email", default=DEMO_EMAIL)
    ap.add_argument("--password", default=DEMO_PASSWORD)
    ap.add_argument("--json", action="store_true", help="print a machine-readable summary")
    args = ap.parse_args()

    try:
        catalog = seed_catalog()
        with httpx.Client(base_url=args.gateway, timeout=10) as gateway:
            status, tokens = ensure_user(gateway, args.email, args.password)
            check_products(gateway, tokens["access_token"], [p["id"] for p in catalog["products"]])
        ops_scopes = check_ops_client(args.identity)
    except (SeedError, httpx.HTTPError, subprocess.TimeoutExpired) as exc:
        print(f"load_demo_data: {exc}", file=sys.stderr)
        return 1

    user = {
        "email": args.email,
        "password": args.password,
        "status": status,
        "access_token": tokens["access_token"],
        "expires_in": tokens["expires_in"],
    }
    if args.json:
        print(json.dumps({**catalog, "demo_user": user, "ops_scopes": ops_scopes.split()}))
    else:
        print_summary(catalog, user, ops_scopes)
    return 0


if __name__ == "__main__":
    sys.exit(main())
