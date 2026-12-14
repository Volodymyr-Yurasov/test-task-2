"""Client IP extraction for the login brute-force limiter."""

import ipaddress

_TRUSTED_PROXY_NETS = [
    ipaddress.ip_network(n)
    for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "127.0.0.0/8")
]


def client_ip(peer: str | None, forwarded_for: str | None) -> str:
    """The peer address, unless the peer is a private-network host (our gateway); then the
    RIGHTMOST X-Forwarded-For entry: with exactly one trusted hop, that is the address the
    gateway appended; everything to its left is client-controlled.
    Identity is not exposed publicly, so a public peer's
    header is never trusted (it could be forged to dodge the limiter)."""
    if not peer:
        return "unknown"
    try:
        peer_ip = ipaddress.ip_address(peer)
    except ValueError:
        return peer
    if forwarded_for and any(peer_ip in net for net in _TRUSTED_PROXY_NETS):
        last = forwarded_for.split(",")[-1].strip()
        try:
            return str(ipaddress.ip_address(last))
        except ValueError:
            pass
    return peer
