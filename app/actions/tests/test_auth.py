"""Tests for the Gestfrota settings models and the Authentication action."""
import uuid
from types import SimpleNamespace

import httpx
import pydantic
import pytest
import respx

from app.actions import handlers
from app.actions.configurations import AuthenticateConfig, PullObservationsConfig
from app.services.errors import IntegrationBadResponseError, IntegrationConfigurationError, \
    IntegrationConnectionError, IntegrationRateLimitError

ENDPOINT = "https://gestfrota.example.test/api/"
LOGIN_URL = f"{ENDPOINT}Token"
AUTH = {"username": "fleet1", "password": "s3cret"}


def make_integration(base_url=ENDPOINT, auth_data=AUTH):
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

@pytest.mark.parametrize("base_url", [None, "", "   "])
def test_a_connection_without_a_base_url_is_a_configuration_error(base_url):
    with pytest.raises(IntegrationConfigurationError, match="base URL"):
        handlers._get_credentials(make_integration(base_url=base_url))


@pytest.mark.parametrize("base_url", [
    "http://gestfrota.example.test/api/", "gestfrota.example.test/api/", "https://", "https://x.test/api/?a=1",
])
def test_the_base_url_must_be_a_plain_https_api_root(base_url):
    with pytest.raises(IntegrationConfigurationError):
        handlers._get_credentials(make_integration(base_url=base_url))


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
async def test_a_missing_base_url_is_reported_as_invalid_settings():
    result = await check(make_integration(base_url=None))
    assert result["valid_credentials"] is False and "base URL" in result["error"]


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
