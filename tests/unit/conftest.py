import pytest


@pytest.fixture(autouse=True)
def _isolate_hash_cache(tmp_path, monkeypatch):
    """Keep unit tests from reading or writing the real ~/.thoa/hash_cache.json."""
    import thoa.core.hash_cache as hc

    monkeypatch.setattr(hc, "CACHE_FILE", tmp_path / "thoa_home" / "hash_cache.json")


@pytest.fixture(autouse=True, scope="session")
def _no_network_api_client():
    """Unit tests never reach a THOA server. `thoa run`'s background environment poller
    is a daemon thread that can outlive a test's patches and fall back to the real
    client; with this, such a call fails at once instead of hitting the configured API."""
    import httpx
    from thoa.core.api_utils import api_client

    def refuse(request):
        raise httpx.ConnectError("unit tests have no network", request=request)

    api_client.client = httpx.Client(base_url=api_client.base_url, transport=httpx.MockTransport(refuse))
    yield
