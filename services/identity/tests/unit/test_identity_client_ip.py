import pytest
from identity.domain.clientip import client_ip

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    "peer", ["10.1.2.3", "172.16.0.5", "172.31.255.1", "192.168.1.9", "127.0.0.1"]
)
def test_private_peer_trusts_first_xff(peer):
    assert client_ip(peer, "203.0.113.7, 10.0.0.1") == "203.0.113.7"


@pytest.mark.parametrize("peer", ["8.8.8.8", "172.32.0.1", "172.15.0.1", "192.169.0.1", "11.0.0.1"])
def test_public_peer_ignores_xff(peer):
    assert client_ip(peer, "203.0.113.7") == peer


def test_private_peer_without_or_with_bad_xff_falls_back_to_peer():
    assert client_ip("10.0.0.2", None) == "10.0.0.2"
    assert client_ip("10.0.0.2", "not-an-ip") == "10.0.0.2"
    assert client_ip("10.0.0.2", "") == "10.0.0.2"


def test_no_peer():
    assert client_ip(None, "203.0.113.7") == "unknown"
