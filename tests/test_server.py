import json
from urllib.parse import parse_qs

import httpx
import pytest

from freshrss_mcp import server
from freshrss_mcp.client import FreshRSSClient

INSTANCE = "https://freshrss.example.test"
EMAIL = "reader@example.test"
PASSWORD = "fake-api-password"
AUTH_TOKEN = "fake-auth-token"
EDIT_TOKEN = "fake-edit-token"


@pytest.fixture(autouse=True)
def server_environment(monkeypatch):
    monkeypatch.setattr(server, "client", None)
    monkeypatch.setenv("FRESHRSS_URL", INSTANCE)
    monkeypatch.setenv("FRESHRSS_EMAIL", EMAIL)
    monkeypatch.setenv("FRESHRSS_API_PASSWORD", PASSWORD)


@pytest.fixture
async def mock_freshrss(monkeypatch):
    clients = []

    def configure(handler):
        def create_client(base_url, email, api_password):
            assert (base_url, email, api_password) == (INSTANCE, EMAIL, PASSWORD)
            client = FreshRSSClient(base_url, email, api_password)
            clients.append(client)
            return client

        def create_http_client(**kwargs):
            return async_client(transport=httpx.MockTransport(handler), **kwargs)

        async_client = httpx.AsyncClient
        monkeypatch.setattr(server, "FreshRSSClient", create_client)
        monkeypatch.setattr(httpx, "AsyncClient", create_http_client)
        return clients

    yield configure

    for client in clients:
        await client.close()


async def test_tool_schemas_exclude_credentials_and_edit_token_tool():
    tools = {tool.name: tool.inputSchema for tool in await server.mcp.list_tools()}
    assert "freshrss_get_token" not in tools
    assert tools["freshrss_authenticate"]["properties"] == {}
    for schema in tools.values():
        for name in ("base_url", "email", "api_password"):
            assert f'"{name}"' not in json.dumps(schema)


@pytest.mark.parametrize(
    "status_code,echo_token,expected_status",
    [(200, False, "OK"), (200, True, "FreshRSS returned a sensitive status"), (403, True, None)],
)
async def test_write_keeps_tokens_internal(mock_freshrss, status_code, echo_token, expected_status):
    endpoints = []

    def handle(request):
        assert request.url.host == "freshrss.example.test"
        endpoint = request.url.path.rsplit("/", 1)[-1]
        endpoints.append(endpoint)
        if endpoint == "ClientLogin":
            assert parse_qs(request.content.decode()) == {
                "Email": [EMAIL],
                "Passwd": [PASSWORD],
            }
            return httpx.Response(200, text=f"Auth={AUTH_TOKEN}")
        assert request.headers["Authorization"] == f"GoogleLogin auth={AUTH_TOKEN}"
        if endpoint == "token":
            return httpx.Response(200, text=EDIT_TOKEN)
        assert parse_qs(request.content.decode())["T"] == [EDIT_TOKEN]
        return httpx.Response(status_code, text=EDIT_TOKEN if echo_token else "OK")

    clients = mock_freshrss(handle)
    result = await server.freshrss_mark_read(server.MarkArticlesParams(article_ids=["item"]))
    assert result["success"] is (status_code == 200)
    assert result.get("status") == expected_status
    auth = await server.freshrss_authenticate()
    assert auth["success"] is True
    assert auth["instance"] == INSTANCE
    assert auth["user"] == EMAIL
    for secret in (AUTH_TOKEN, EDIT_TOKEN, PASSWORD):
        assert secret not in repr((auth, result))
    assert endpoints == ["ClientLogin", "token", "edit-tag"]
    assert len(clients) == 1


async def test_missing_environment_does_not_create_client(monkeypatch):
    monkeypatch.delenv("FRESHRSS_API_PASSWORD")

    def unexpected_client(*args):
        pytest.fail("A client was created without the environment password")

    monkeypatch.setattr(server, "FreshRSSClient", unexpected_client)
    assert (await server.freshrss_authenticate())["success"] is False
    assert server.client is None


async def test_failed_authentication_can_retry(mock_freshrss, caplog):
    attempts = 0

    def handle(request):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(401, text=PASSWORD)
        return httpx.Response(200, text=f"Auth={AUTH_TOKEN}")

    clients = mock_freshrss(handle)
    result = await server.freshrss_authenticate()
    assert result["success"] is False
    assert PASSWORD not in repr(result)
    assert PASSWORD not in caplog.text
    assert server.client is None
    assert clients[0]._client.is_closed

    assert (await server.freshrss_authenticate())["success"] is True
    assert attempts == 2
