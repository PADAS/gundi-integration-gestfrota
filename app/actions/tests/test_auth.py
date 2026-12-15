"""Tests for the Gestfrota settings models and the Authentication action."""
import uuid
from types import SimpleNamespace

import httpx
import pydantic
import pytest
import respx

from app.actions import handlers
from app.actions.configurations import DEFAULT_ENDPOINT, AuthenticateConfig, PullObservationsConfig
from app.services.errors import IntegrationBadResponseError, IntegrationConfigurationError, \
    IntegrationConnectionError, IntegrationRateLimitError

ENDPOINT = "https://gestfrota.example.test/api/"
LOGIN_URL = f"{ENDPOINT}Token"
AUTH = {"endpoint": ENDPOINT, "username": "fleet1", "password": "s3cret"}


def auth(endpoint):
    """The Authentication settings with another Connection URL."""
    return {**AUTH, "endpoint": endpoint}


def make_integration(auth_data=AUTH, base_url=""):
    # The portal shows no base URL for this type, so connections have none (see DEFAULT_ENDPOINT).
    configurations = []
    if auth_data is not None:
        configurations.append(SimpleNamespace(action=SimpleNamespace(value="auth"), data=auth_data))
    return SimpleNamespace(id=uuid.uuid4(), base_url=base_url, configurations=configurations)


# Settings models

def test_password_is_a_masked_secret():
    config = AuthenticateConfig.parse_obj(AUTH)
    assert isinstance(config.password, pydantic.SecretStr)
    assert "s3cret" not in repr(config) and "s3cret" not in str(config.dict())
    assert AuthenticateConfig.schema()["properties"]["password"]["format"] == "password"


@pytest.mark.parametrize("data", [
    {"username": "  ", "password": "s3cret"},
    {"username": "fleet1", "password": ""},
    {"username": "fleet1"},
])
def test_blank_or_missing_credentials_are_invalid(data):
    with pytest.raises(pydantic.ValidationError):
        AuthenticateConfig.parse_obj(data)


def test_pull_config_defaults_to_4_days_like_v1():
    assert PullObservationsConfig().initial_lookback_days == 4


@pytest.mark.parametrize("days", [0, 8])
def test_pull_config_lookback_is_bounded(days):
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(initial_lookback_days=days)


# The API root

def test_the_connection_url_is_the_first_authentication_field_with_gestfrotas_address_as_default():
    schema = AuthenticateConfig.schema()
    assert schema["properties"]["endpoint"]["title"] == "Connection URL"
    assert schema["properties"]["endpoint"]["default"] == DEFAULT_ENDPOINT == "https://app.gestfrota.co.mz/api/"
    assert "endpoint" not in schema.get("required", [])
    assert AuthenticateConfig.ui_schema()["ui:order"][:3] == ["endpoint", "username", "password"]


@pytest.mark.parametrize("data", [
    {"username": "fleet1", "password": "s3cret"},  # saved before the field existed
    auth(None), auth(""), auth("   "),  # the portal saves a cleared field as ""
])
def test_a_blank_or_missing_connection_url_is_gestfrotas_address(data):
    assert handlers._get_credentials(make_integration(auth_data=data)).endpoint == DEFAULT_ENDPOINT


def test_the_connection_url_is_trimmed():
    assert handlers._get_credentials(make_integration(auth_data=auth(f"  {ENDPOINT}\n"))).endpoint == ENDPOINT


def test_the_connection_url_is_masked_in_failure_events():
    """The runner attaches the saved settings to every failure event; a password typed into the URL must not go out."""
    from app.services.redaction import redact_config_data
    data = {**AUTH, "endpoint": "https://bob:s3cretPW@app.gestfrota.co.mz/api/"}
    config_data = {"configurations": [{"action": {"value": "auth"}, "data": data}]}
    redacted = redact_config_data(config_data, action_id="pull_observations",
                                  config_models={"auth": AuthenticateConfig})
    assert "s3cretPW" not in str(redacted) and "s3cret" not in str(redacted)


def test_the_connections_base_url_is_not_used():
    integration = make_integration(base_url="https://elsewhere.example.test/api/")
    assert handlers._get_credentials(integration).endpoint == ENDPOINT


@pytest.mark.parametrize("base_url", [
    "http://gestfrota.example.test/api/", "gestfrota.example.test/api/", "https://", "https://x.test/api/?a=1",
])
def test_the_connection_url_must_be_a_plain_https_api_root(base_url):
    with pytest.raises(IntegrationConfigurationError, match="check the Connection URL"):
        handlers._get_credentials(make_integration(auth_data=auth(base_url)))


@pytest.mark.parametrize("base_url", [
    "https://gestfrota.example.test:abc/api/", "https://gestfrota.example.test:99999/api/",
    "https://gestfrota.example.test:0/api/", "https://:443/api/", "https://user@/api/",
    "https://gestfrota example.test/api/",
])
def test_the_connection_url_needs_a_valid_host_and_port(base_url):
    with pytest.raises(IntegrationConfigurationError, match="invalid host or port"):
        handlers._get_credentials(make_integration(auth_data=auth(base_url)))


@pytest.mark.parametrize("base_url", [
    "https://fleet1:s3cret@gestfrota.example.test/api/", "https://fleet1@gestfrota.example.test/api/",
])
def test_the_connection_url_must_not_carry_credentials(base_url):
    with pytest.raises(IntegrationConfigurationError, match="must not contain a username or password") as error:
        handlers._get_credentials(make_integration(auth_data=auth(base_url)))
    assert "s3cret" not in error.value.message and "fleet1" not in error.value.message


@pytest.mark.parametrize("base_url", ["https://gestfrota.example.test:8443/api/", "https://10.0.0.5/api/"])
def test_a_connection_url_with_a_port_or_an_ip_is_accepted(base_url):
    assert handlers._get_credentials(make_integration(auth_data=auth(base_url))).endpoint == base_url


@pytest.mark.asyncio
async def test_a_url_httpx_refuses_at_the_request_is_reported_as_invalid_settings_too(mocker):
    mocker.patch.object(handlers.client, "login", side_effect=handlers.GestfrotaConnectionError(
        what="login", error=httpx.InvalidURL("Invalid port")))
    result = await check()
    assert result["valid_credentials"] is False and "check the Connection URL" in result["error"]
    assert "Invalid port" not in result["error"]  # httpx's text can repeat the URL


@pytest.mark.asyncio
async def test_a_bad_port_is_reported_as_invalid_settings_not_a_crash():
    result = await check(data=auth("https://gestfrota.example.test:abc/api/"))
    assert result["valid_credentials"] is False and "invalid host or port" in result["error"]


def test_the_password_stays_masked_in_the_credentials():
    credentials = handlers._get_credentials(make_integration())
    assert "s3cret" not in repr(credentials)
    assert credentials.password.get_secret_value() == "s3cret"


def test_invalid_stored_credentials_name_the_fields_not_the_values():
    with pytest.raises(IntegrationConfigurationError) as error:
        handlers._get_credentials(make_integration(auth_data={"username": "fleet1", "password": ""}))
    assert "password" in error.value.message


def test_a_connection_without_credentials_is_a_configuration_error():
    with pytest.raises(IntegrationConfigurationError, match="credentials"):
        handlers._get_credentials(make_integration(auth_data=None))


# The Authentication action

async def check(integration=None, data=AUTH):
    return await handlers.action_auth(integration=integration or make_integration(),
                                      action_config=AuthenticateConfig.parse_obj(data))


@pytest.mark.asyncio
async def test_valid_credentials():
    with respx.mock:
        respx.post(LOGIN_URL).mock(return_value=httpx.Response(200, json={"accessToken": "abc"}))
        assert await check() == {"valid_credentials": True}


@pytest.mark.asyncio
async def test_wrong_credentials():
    with respx.mock:
        respx.post(LOGIN_URL).mock(return_value=httpx.Response(401))
        result = await check()
    assert result["valid_credentials"] is False
    assert "Gestfrota refused the login" in result["error"] and "s3cret" not in result["error"]


@pytest.mark.asyncio
async def test_an_http_connection_url_is_reported_as_invalid_settings():
    result = await check(data=auth("http://gestfrota.example.test/api/"))
    assert result["valid_credentials"] is False and "check the Connection URL" in result["error"]


@pytest.mark.asyncio
async def test_the_connection_test_logs_in_at_gestfrotas_address_by_default():
    with respx.mock:
        route = respx.post(f"{DEFAULT_ENDPOINT}Token").mock(return_value=httpx.Response(200, json={"accessToken": "a"}))
        assert await check(data={"username": "fleet1", "password": "s3cret"}) == {"valid_credentials": True}
    assert route.called


@pytest.mark.asyncio
@pytest.mark.parametrize("response, error", [
    (httpx.ConnectError("refused"), IntegrationConnectionError),
    (httpx.Response(429), IntegrationRateLimitError),
    (httpx.Response(503), IntegrationBadResponseError),
])
async def test_failures_that_say_nothing_about_the_credentials_fail_the_check(response, error):
    with respx.mock:
        route = respx.post(LOGIN_URL)
        route.mock(side_effect=response) if isinstance(response, Exception) else route.mock(return_value=response)
        with pytest.raises(error):
            await check()


def test_a_username_pasted_with_spaces_is_trimmed():
    assert AuthenticateConfig.parse_obj({"username": " fleet1\n", "password": "x"}).username == "fleet1"
