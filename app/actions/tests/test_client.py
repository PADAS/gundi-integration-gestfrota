"""Tests for the Gestfrota API client.

The request and parsing cases follow cdip-integrations/gestfrota/gestfrota_v2_migration.feature; the
point strings are the shapes the v1 connector read (and the ones it crashed on).
"""
import json
from datetime import datetime, timezone

import httpx
import pytest
import respx

from app.actions import client
from app.actions.client import (
    GestfrotaAuthError,
    GestfrotaBadResponse,
    GestfrotaConnectionError,
    GestfrotaForbidden,
    GestfrotaNotFound,
    GestfrotaRateLimited,
    GestfrotaRequestRejected,
    GestfrotaTokenExpired,
)

ENDPOINT = "https://gestfrota.example.test/api/"
TS = 1765454400000  # 2025-12-11T12:00:00Z
AT = datetime(2025, 12, 11, 12, 0, tzinfo=timezone.utc)


# Login

@pytest.mark.asyncio
async def test_login_sends_the_credentials_as_typed_and_reads_the_access_token():
    with respx.mock:
        route = respx.post(f"{ENDPOINT}Token").mock(return_value=httpx.Response(200, json={"accessToken": "abc"}))
        token = await client.login(ENDPOINT, "fleet1", "s3cret")
    assert token == "abc"
    assert json.loads(route.calls.last.request.content) == {
        "username": "fleet1", "password": "s3cret", "subuserid": 0, "language": "en-us"}


@pytest.mark.asyncio
async def test_an_endpoint_without_a_trailing_slash_still_reaches_the_api():
    with respx.mock:
        route = respx.post(f"{ENDPOINT}Token").mock(return_value=httpx.Response(200, json={"accessToken": "abc"}))
        await client.login(ENDPOINT.rstrip("/"), "fleet1", "s3cret")
    assert route.called


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 401, 403])
async def test_a_refused_login_is_an_auth_error(status):
    with respx.mock:
        respx.post(f"{ENDPOINT}Token").mock(return_value=httpx.Response(status))
        with pytest.raises(GestfrotaAuthError) as error:
            await client.login(ENDPOINT, "fleet1", "s3cret")
    assert error.value.status_code == status
    assert "s3cret" not in str(error.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [{}, {"accessToken": ""}, {"accessToken": None}, []])
async def test_a_login_without_a_token_is_a_bad_response_not_wrong_credentials(body):
    # e.g. a base URL pointing at another service: the user should fix the URL, not the password.
    with respx.mock:
        respx.post(f"{ENDPOINT}Token").mock(return_value=httpx.Response(200, json=body))
        with pytest.raises(GestfrotaBadResponse):
            await client.login(ENDPOINT, "fleet1", "s3cret")


@pytest.mark.asyncio
@pytest.mark.parametrize("status, error", [(429, GestfrotaRateLimited), (500, GestfrotaRequestRejected)])
async def test_login_failures_that_say_nothing_about_the_credentials(status, error):
    with respx.mock:
        respx.post(f"{ENDPOINT}Token").mock(return_value=httpx.Response(status))
        with pytest.raises(error) as raised:
            await client.login(ENDPOINT, "fleet1", "s3cret")
    assert not isinstance(raised.value, GestfrotaAuthError)


@pytest.mark.asyncio
async def test_an_api_root_httpx_cant_send_to_is_a_connection_error():
    with pytest.raises(GestfrotaConnectionError) as error:
        await client.login("https://gestfrota.example.test:abc/api/", "fleet1", "s3cret")
    assert isinstance(error.value.error, httpx.InvalidURL)


@pytest.mark.asyncio
async def test_an_unreachable_api_is_a_connection_error():
    with respx.mock:
        respx.post(f"{ENDPOINT}Token").mock(side_effect=httpx.ConnectError("refused"))
        with pytest.raises(GestfrotaConnectionError) as error:
            await client.login(ENDPOINT, "fleet1", "s3cret")
    assert isinstance(error.value.error, httpx.ConnectError)


# Vehicles

@pytest.mark.asyncio
async def test_vehicles_are_listed_with_a_bearer_token():
    records = [
        {"main": {"id": 7, "imei": 356000000000001, "name": "Land Cruiser 3", "plate": "ABC"}},
        {"main": {"id": "8", "imei": "", "name": "  "}},
        {"main": {"imei": 1}},          # no id
        {"other": {}},                   # no main
        "not a record",
    ]
    with respx.mock:
        route = respx.get(f"{ENDPOINT}Objects").mock(return_value=httpx.Response(200, json=records))
        vehicles = await client.get_vehicles(ENDPOINT, "abc")
    assert route.calls.last.request.headers["Authorization"] == "Bearer abc"
    assert [(v.id, v.object_id, v.imei, v.name) for v in vehicles] == [
        ("7", 7, "356000000000001", "Land Cruiser 3"), ("8", "8", None, None)]
    assert vehicles[0].main == records[0]["main"]
    assert vehicles.unreadable == 3


@pytest.mark.asyncio
async def test_an_empty_vehicle_list():
    with respx.mock:
        respx.get(f"{ENDPOINT}Objects").mock(return_value=httpx.Response(200, content=b""))
        assert await client.get_vehicles(ENDPOINT, "abc") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status, error", [
    (401, GestfrotaTokenExpired), (403, GestfrotaForbidden), (404, GestfrotaNotFound),
    (429, GestfrotaRateLimited), (502, GestfrotaRequestRejected),
])
async def test_data_request_statuses_raise_their_own_errors(status, error):
    with respx.mock:
        respx.get(f"{ENDPOINT}Objects").mock(return_value=httpx.Response(status))
        with pytest.raises(error) as raised:
            await client.get_vehicles(ENDPOINT, "abc")
    assert type(raised.value) is error
    assert raised.value.status_code == status


@pytest.mark.asyncio
@pytest.mark.parametrize("content", [b"{", b'{"a": 1}'])
async def test_an_unreadable_vehicle_list_is_a_bad_response(content):
    with respx.mock:
        respx.get(f"{ENDPOINT}Objects").mock(return_value=httpx.Response(200, content=content))
        with pytest.raises(GestfrotaBadResponse):
            await client.get_vehicles(ENDPOINT, "abc")


# Track

@pytest.mark.asyncio
async def test_the_track_request_and_its_points():
    body = {"track": {"intervals": [{"point": f"{TS} -25.9 32.6 40 55 180 9"}]}}
    with respx.mock:
        route = respx.post(f"{ENDPOINT}ObjectsHistory").mock(return_value=httpx.Response(200, json=body))
        track = await client.get_track(ENDPOINT, "abc", 7, TS - 1000, TS + 1000)
    request = route.calls.last.request
    assert request.headers["Authorization"] == "Bearer abc"
    assert json.loads(request.content) == {"from": TS - 1000, "till": TS + 1000, "objectID": 7}
    assert track.points == [client.Point(recorded_at=AT, timestamp_ms=TS, latitude=-25.9, longitude=32.6, details={
        "latitude": "-25.9", "longitude": "32.6", "altitude": "40", "speed": "55", "direction": "180",
        "satCount": "9"})]
    assert track.unreadable == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [
    httpx.Response(200, content=b""),                     # the v1 guardrail (68ea922)
    httpx.Response(200, json={"track": None}),
    httpx.Response(200, json={}),
    httpx.Response(200, json={"track": {}}),
    httpx.Response(200, json={"track": {"intervals": []}}),
])
async def test_no_track(response):
    with respx.mock:
        respx.post(f"{ENDPOINT}ObjectsHistory").mock(return_value=response)
        track = await client.get_track(ENDPOINT, "abc", 7, 0, 1)
    assert track.points == [] and track.unreadable == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [[], {"track": []}, {"track": {"intervals": "x"}}])
async def test_an_unreadable_track_is_a_bad_response(body):
    with respx.mock:
        respx.post(f"{ENDPOINT}ObjectsHistory").mock(return_value=httpx.Response(200, json=body))
        with pytest.raises(GestfrotaBadResponse):
            await client.get_track(ENDPOINT, "abc", 7, 0, 1)


# Parsing intervals (each case was run through the v1 transform; see plan.md "Review notes")

def points_of(*intervals):
    track = client.parse_intervals(list(intervals))
    return [(p.timestamp_ms, p.latitude, p.longitude) for p in track.points], track.unreadable


def test_a_single_point():
    assert points_of({"point": f"{TS} -25.9 32.6 40 55 180 9"}) == ([(TS, -25.9, 32.6)], 0)


def test_several_points_with_repeated_spaces_and_a_short_last_group():
    run = f"{TS} -25.9 32.6 40 55 180 9  {TS + 60000} -25.8 32.7 41 50 170 8 {TS + 120000} -25.7 32.8"
    assert points_of({"points": run}) == (
        [(TS, -25.9, 32.6), (TS + 60000, -25.8, 32.7), (TS + 120000, -25.7, 32.8)], 0)


def test_a_point_with_only_time_and_position_is_read_without_the_other_values():
    track = client.parse_intervals([{"point": f"{TS} -25.9 32.6"}])
    assert track.points[0].details == {"latitude": "-25.9", "longitude": "32.6"}


def test_a_point_with_repeated_spaces_is_read():
    # v1 crashed on this one (AttributeError from its fallback to "points").
    assert points_of({"point": f"{TS}  -25.9 32.6 40 55 180 9"}) == ([(TS, -25.9, 32.6)], 0)


@pytest.mark.parametrize("interval", [
    {"point": f"{TS} -25.9"},                       # too short
    {"point": f"{TS} abc 32.6 40 55 180 9"},        # not a number
    {"point": "abc -25.9 32.6"},                    # timestamp not a number
    {"point": f"{TS} nan 32.6"},                    # not a finite number
    {"point": f"{10 ** 20} -25.9 32.6"},            # a timestamp no date can hold
    {"point": "9 -25.9 32.6"},                      # a 1970 timestamp: a shifted group (see below)
    {"foo": 1},                                     # neither "point" nor "points"
    {"point": ""},
    "not an interval",
])
def test_unreadable_intervals_are_counted_not_fatal(interval):
    assert points_of(interval, {"point": f"{TS} -25.9 32.6"}) == ([(TS, -25.9, 32.6)], 1)


def test_an_unreadable_point_falls_back_to_points_as_in_v1():
    assert points_of({"point": "garbled", "points": f"{TS} -25.9 32.6"}) == ([(TS, -25.9, 32.6)], 0)


def test_a_readable_point_wins_over_points_as_in_v1():
    assert points_of({"point": f"{TS} -25.9 32.6", "points": f"{TS + 1} 1 1"}) == ([(TS, -25.9, 32.6)], 0)


def test_each_bad_group_in_points_is_counted_and_the_sample_kept_short():
    run = f"{TS} -25.9 32.6 40 55 180 9 {TS + 1} x 32.6 40 55 180 9 {TS + 2}"
    track = client.parse_intervals([{"points": run}])
    assert [p.timestamp_ms for p in track.points] == [TS]
    assert track.unreadable == 2
    long = client.parse_intervals([{"weird": "y" * 1000}])
    assert len(long.sample) == client.SAMPLE_LENGTH


def test_a_short_point_inside_points_costs_only_itself():
    # The first point lacks its satellite count. v1 cut every 7 values, so every later point started
    # mid-point; each point here starts at its timestamp.
    run = f"{TS} -25.9 32.6 40 55 180 {TS + 60000} -25.8 32.7 41 50 170 9 {TS + 120000} -25.7 32.8 42 45 160 8"
    assert points_of({"points": run}) == (
        [(TS, -25.9, 32.6), (TS + 60000, -25.8, 32.7), (TS + 120000, -25.7, 32.8)], 0)


def test_values_outside_any_point_are_counted_and_the_points_around_them_kept():
    run = f"x y {TS} -25.9 32.6 40 55 180 9 99 98 {TS + 60000} -25.8 32.7"
    assert points_of({"points": run}) == ([(TS, -25.9, 32.6), (TS + 60000, -25.8, 32.7)], 2)
