"""Helpers shared by the identity integration tests."""

from pathlib import Path

import httpx

PASSWORD = "correct-horse-1"


def client_secret(secrets_dir: Path, name: str) -> str:
    return (secrets_dir / f"client_{name}_secret").read_text().strip()


async def register(client: httpx.AsyncClient, email: str, password: str = PASSWORD) -> dict:
    r = await client.post("/auth/register", json={"email": email, "password": password})
    assert r.status_code == 201, r.text
    return r.json()


async def login(client: httpx.AsyncClient, email: str, password: str = PASSWORD) -> dict:
    r = await client.post("/auth/login", json={"email": email, "password": password})
    assert r.status_code == 200, r.text
    return r.json()
