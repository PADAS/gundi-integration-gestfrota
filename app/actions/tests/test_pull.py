"""Tests for the Pull Observations action.

Scenarios follow cdip-integrations/gestfrota/gestfrota_v2_migration.feature. A fake Gestfrota API
(below) serves vehicles and tracks the way the v1 connector used the real one.
"""
import asyncio
import json
import logging
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pydantic
import pytest
import respx
import stamina
from pydantic import SecretStr
from gundi_client_v2.errors import GundiAPIError

from app.actions import client, handlers
from app.actions.configurations import PullObservationsConfig
from app.services.activity_logger import ephemeral_run
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
)

HOST = "https://gestfrota.example.test"
ENDPOINT = f"{HOST}/api/"
AUTH = {"endpoint": ENDPOINT, "username": "fleet1", "password": "s3cret"}
NOW = 1796990400.0  # 2026-12-11T12:00:00Z
NOW_MS = int(NOW * 1000)
MINUTE = 60_000
DAY = 24 * 60 * MINUTE


# Fakes

class FakeGestfrota:
    """Gestfrota's API as the v1 connector used it, with failures tests can switch on."""

    def __init__(self):
        self.vehicles = []
        self.points = {}      # object id -> [(ms, lat, lon)]
        self.raw = {}         # object id -> intervals served as they are
        self.failures = {}    # object id or "Objects" -> statuses or exceptions, one per request (the last repeats)
        self.valid_tokens = set()
        self.logins = 0
        self.unauthorized = 0  # requests refused for their token
        self.refuse_login = False
        self.history_requests = []  # (object id, from, till)
        self.now = NOW
        self.clock = 0.0
        self.time_runs_out_after = None  # an object id: once its track is served, the run's time is up
        self.on_request = None  # a function called with every request before it's answered
        self.tokens_end_at = set()  # object ids: the next track request of each ends every token, as a login
        # elsewhere may (each once)
        self.clock_jumps_to = handlers.settings.MAX_ACTION_EXECUTION_TIME - (
            handlers.STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS + handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS) / 2

    def add_vehicle(self, object_id, imei="__default__", name=None, **fields):
        main = {"id": object_id, "imei": 356000000000000 + object_id if imei == "__default__" else imei,
                "name": name if name is not None else f"Vehicle {object_id}", "comment": "", "flags": 0,
                "iconId": 1, "inventoryNumber": "inv", **fields}
        self.vehicles.append({"main": main})
        return main

    def add_point(self, object_id, ms, lat=-25.9, lon=32.6):
        self.points.setdefault(object_id, []).append((ms, lat, lon))

    def fail(self, key, *statuses):
        self.failures[key] = list(statuses)

    def _failure(self, key):
        statuses = self.failures.get(key)
        if statuses:
            return statuses.pop(0) if len(statuses) > 1 else statuses[0]
        return None

    def _answer_failure(self, key):
        status = self._failure(key)
        if status is None:
            return None
        if isinstance(status, Exception):
            raise status
        return httpx.Response(status)

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if self.on_request is not None:
            self.on_request(request)
        if path == "/api/ObjectsHistory" and json.loads(request.content)["objectID"] in self.tokens_end_at:
            self.tokens_end_at.discard(json.loads(request.content)["objectID"])
            self.valid_tokens.clear()
        if path == "/api/Token":
            self.logins += 1
            body = json.loads(request.content)
            assert body["language"] == "en-us" and body["subuserid"] == 0
            if self.refuse_login or (body["username"], body["password"]) != (AUTH["username"], AUTH["password"]):
                return httpx.Response(401)
            token = f"tok-{self.logins}"
            self.valid_tokens.add(token)
            return httpx.Response(200, json={"accessToken": token})
        if request.headers.get("Authorization", "").removeprefix("Bearer ") not in self.valid_tokens:
            self.unauthorized += 1
            return httpx.Response(401)
        if path == "/api/Objects":
            return self._answer_failure("Objects") or httpx.Response(200, json=self.vehicles)
        assert path == "/api/ObjectsHistory", path
        body = json.loads(request.content)
        object_id = body["objectID"]
        self.history_requests.append((object_id, body["from"], body["till"]))
        if object_id == self.time_runs_out_after:
            self.clock = self.clock_jumps_to
        if (failure := self._answer_failure(object_id)) is not None:
            return failure
        if object_id in self.raw:
            intervals = self.raw[object_id]
        else:
            intervals = [{"point": f"{ms} {lat} {lon} 40 55 180 9"} for ms, lat, lon in self.points.get(object_id, [])
                         if body["from"] <= ms <= body["till"]]
        if not intervals:
            return httpx.Response(200, content=b"")
        return httpx.Response(200, json={"track": {"intervals": intervals}})

    def expire_tokens(self):
        self.valid_tokens.clear()


class InMemoryState:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get_state(self, integration_id, action_id, source_id="no-source"):
        return json.loads(json.dumps(self.values.get((integration_id, action_id, source_id), {})))

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        self.values[(integration_id, action_id, source_id)] = json.loads(json.dumps(state))

    async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in self.values:
            return False
        self.values[key] = 1
        self.ttls[key] = ttl_seconds
        return True

    async def delete_state(self, integration_id, action_id, source_id="no-source"):
        self.values.pop((integration_id, action_id, source_id), None)

    def expire_reports(self):
        """What Redis does when the report keys' TTL runs out."""
        for key in [k for k in self.values if k[2].startswith(handlers.REPORTED_SOURCE_ID)]:
            del self.values[key]
        self.values = {k: v for k, v in self.values.items() if k[2] != handlers.UNREADABLE_REPORT_SOURCE_ID}

    def vehicle(self, integration, object_id):
        return self.values.get((str(integration.id), "pull_observations", f"vehicle:{object_id}"), {})


# Fixtures

@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def api(mocker):
    fake = FakeGestfrota()
    mocker.patch.object(handlers, "_clock", side_effect=lambda: fake.clock)
    mocker.patch.object(handlers, "_now", side_effect=lambda: fake.now)
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


@pytest.fixture
def state(mocker):
    store = InMemoryState()
    mocker.patch.object(handlers, "state_manager", store)
    return store


@pytest.fixture
def sent(mocker):
    return mocker.patch.object(handlers, "send_observations_to_gundi", new_callable=AsyncMock, return_value={})


@pytest.fixture
def warnings(mocker):
    return mocker.patch.object(handlers, "log_action_activity", new_callable=AsyncMock)


@pytest.fixture(autouse=True)
def activity(mocker):
    return mocker.patch("app.services.activity_logger.publish_event", new_callable=AsyncMock)


@pytest.fixture
def integration():
    return SimpleNamespace(id=uuid.uuid4(), base_url="",
                           configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"), data=AUTH)])


async def pull(integration, **config):
    return await handlers.action_pull_observations(integration=integration,
                                                   action_config=PullObservationsConfig(**config))


def observations(sent):
    return [o for call in sent.call_args_list for o in call.kwargs["observations"]]


def sent_times(sent, source=None):
    return [o["recorded_at"] for o in observations(sent) if source is None or o["source"] == source]


def titles(warnings):
    return [call.kwargs["title"] for call in warnings.call_args_list]


def warning_data(warnings, starts_with):
    return [call.kwargs["data"] for call in warnings.call_args_list if call.kwargs["title"].startswith(starts_with)]


def iso(ms):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


# The observation and the first run

@pytest.mark.asyncio
async def test_first_run_sends_a_point_as_v1_shaped_it(api, state, sent, warnings, integration):
    api.add_vehicle(7, imei=356000000000001, name="Land Cruiser 3", plate="ABC")
    api.add_point(7, NOW_MS - 10 * MINUTE)

    result = await pull(integration)

    assert observations(sent) == [{
        "source": "356000000000001",
        "source_name": "Land Cruiser 3",
        # v1 got its subject type from Gundi v1's device-group settings; v2 sends the connection's, truck by default.
        "subject_type": "truck",
        "type": "tracking-device",
        "recorded_at": iso(NOW_MS - 10 * MINUTE),
        "location": {"lat": -25.9, "lon": 32.6},
        "additional": {"imei": 356000000000001, "name": "Land Cruiser 3", "plate": "ABC",
                       "latitude": "-25.9", "longitude": "32.6", "altitude": "40", "speed": "55",
                       "direction": "180", "satCount": "9"},
    }]
    assert api.history_requests == [(7, NOW_MS - 4 * DAY, NOW_MS)]
    assert state.vehicle(integration, 7) == {"cursor": NOW_MS - 10 * MINUTE}
    assert result == {"vehicles": 1, "observations_sent": 1, "observations_rejected": 0,
                      "dropped": {"zero_position": 0, "out_of_range": 0, "at_or_before_cursor": 0, "duplicate": 0,
                                  "in_the_future": 0},
                      "unreadable_track_items": 0, "vehicles_skipped": 0, "vehicles_left_for_next_run": 0,
                      "vehicle_records_unreadable": 0}
    assert titles(warnings) == []


@pytest.mark.asyncio
async def test_the_configured_subject_type_is_sent(api, state, sent, warnings, integration):
    api.add_vehicle(7)
    api.add_vehicle(8)
    api.add_point(7, NOW_MS - 10 * MINUTE)
    api.add_point(8, NOW_MS - 9 * MINUTE)

    await pull(integration, subject_type="car")

    assert [o["subject_type"] for o in observations(sent)] == ["car", "car"]


@pytest.mark.parametrize("value", [None, "", "   "])
def test_a_cleared_subject_type_falls_back_to_truck(value):
    # The portal saves a cleared field as "", and Gundi drops an empty subject type: new subjects would be rangers.
    assert PullObservationsConfig(subject_type=value).subject_type == "truck"


def test_a_subject_type_is_trimmed_and_lowercased():
    # EarthRanger matches subtypes exactly and creates unknown ones, so "Truck" would not be a truck.
    assert PullObservationsConfig(subject_type="  Truck ").subject_type == "truck"


def test_a_connection_saved_before_the_field_existed_gets_truck():
    assert PullObservationsConfig.parse_obj({}).subject_type == "truck"


def test_a_subject_type_longer_than_earthranger_allows_is_refused():
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(subject_type="x" * 41)
    assert PullObservationsConfig.schema()["properties"]["subject_type"]["maxLength"] == 40


def test_the_subject_type_shows_in_the_portal_form_after_the_lookback():
    schema = PullObservationsConfig.schema()["properties"]["subject_type"]
    assert (schema["title"], schema["default"]) == ("Subject type", "truck")
    assert PullObservationsConfig.ui_schema()["ui:order"] == ["run_on_schedule", "initial_lookback_days", "subject_type"]


@pytest.mark.asyncio
async def test_the_first_run_covers_the_configured_days(api, state, sent, warnings, integration):
    api.add_vehicle(7)
    await pull(integration, initial_lookback_days=2)
    assert api.history_requests == [(7, NOW_MS - 2 * DAY, NOW_MS)]


@pytest.mark.asyncio
async def test_a_vehicle_missing_an_optional_field_is_still_sent(api, state, sent, warnings, integration):
    main = api.add_vehicle(7)
    del main["comment"], main["inventoryNumber"]  # v1 raised KeyError and the whole job stopped
    api.add_point(7, NOW_MS - MINUTE)
    await pull(integration)
    assert len(observations(sent)) == 1


@pytest.mark.asyncio
async def test_a_vehicle_without_a_name_is_named_after_its_imei(api, state, sent, warnings, integration):
    api.add_vehicle(7, name="")
    api.add_point(7, NOW_MS - MINUTE)
    await pull(integration)
    assert observations(sent)[0]["source_name"] == observations(sent)[0]["source"]


# Cursors

@pytest.mark.asyncio
async def test_each_vehicle_continues_from_its_own_newest_point(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - 120 * MINUTE)
    api.add_point(2, NOW_MS - 10 * MINUTE)
    await pull(integration)
    sent.reset_mock()
    api.history_requests.clear()
    api.now += 600

    await pull(integration)

    assert sorted(api.history_requests) == [(1, NOW_MS - 120 * MINUTE, NOW_MS + 10 * MINUTE),
                                            (2, NOW_MS - 10 * MINUTE, NOW_MS + 10 * MINUTE)]
    assert observations(sent) == []  # the points at each cursor are not sent again
    assert state.vehicle(integration, 1)["cursor"] == NOW_MS - 120 * MINUTE


@pytest.mark.asyncio
async def test_a_point_uploaded_late_is_still_sent(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - 180 * MINUTE)
    await pull(integration)
    # Out of coverage: the next run, an hour later, gets nothing new.
    api.now += 3600
    await pull(integration)
    # Then the vehicle uploads what it buffered, recorded before that run.
    api.add_point(1, NOW_MS - 120 * MINUTE)
    api.add_point(1, NOW_MS - 30 * MINUTE)
    sent.reset_mock()
    api.now += 600

    await pull(integration)

    assert sent_times(sent) == [iso(NOW_MS - 120 * MINUTE), iso(NOW_MS - 30 * MINUTE)]


@pytest.mark.asyncio
async def test_a_vehicle_silent_for_long_is_read_back_no_further_than_the_lookback(api, state, sent, warnings,
                                                                                   integration):
    api.add_vehicle(1)
    await state.set_state(str(integration.id), "pull_observations", {"cursor": NOW_MS - 30 * DAY},
                          source_id="vehicle:1")
    await pull(integration)
    assert api.history_requests == [(1, NOW_MS - 4 * DAY, NOW_MS)]


@pytest.mark.asyncio
async def test_a_cursor_saved_in_the_future_is_ignored_and_the_lookback_read(api, state, sent, warnings,
                                                                            integration):
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - DAY)
    await state.set_state(str(integration.id), "pull_observations", {"cursor": NOW_MS + 365 * DAY},
                          source_id="vehicle:1")
    await pull(integration)
    assert api.history_requests == [(1, NOW_MS - 4 * DAY, NOW_MS)]
    assert sent_times(sent) == [iso(NOW_MS - DAY)]
    assert state.vehicle(integration, 1)["cursor"] == NOW_MS - DAY


@pytest.mark.asyncio
@pytest.mark.parametrize("damaged", [["not", "an", "object"], "text", 42, None])
async def test_saved_state_that_is_not_an_object_is_treated_as_empty(api, state, sent, warnings, integration,
                                                                     damaged):
    api.add_vehicle(1)
    await pull(integration)  # saves the token
    integration_id = str(integration.id)
    tokens = [k for k in state.values if k[1] == handlers.TOKEN_ACTION_ID]
    assert tokens
    for key in tokens + [(integration_id, "pull_observations", "vehicle:1"),
                         (integration_id, "pull_observations", handlers.RESUME_SOURCE_ID)]:
        state.values[key] = damaged
    api.add_point(1, NOW_MS - MINUTE)

    result = await pull(integration)

    assert sent_times(sent) == [iso(NOW_MS - MINUTE)]
    assert result["vehicles_skipped"] == 0
    assert state.vehicle(integration, 1)["cursor"] == NOW_MS - MINUTE


@pytest.mark.asyncio
async def test_a_point_dated_in_the_future_waits_for_its_time_and_is_sent_once(api, state, sent, warnings,
                                                                             integration):
    api.add_vehicle(1)
    # A tracker's clock a day fast, served whatever the window asked for.
    api.raw[1] = [{"point": f"{NOW_MS + DAY} -25.9 32.6"}]

    result = await pull(integration)
    assert observations(sent) == []
    assert result["dropped"]["in_the_future"] == 1
    assert "cursor" not in state.vehicle(integration, 1)

    api.now += 24 * 3600 + 600  # its time has come
    await pull(integration)
    api.now += 600
    await pull(integration)
    assert sent_times(sent) == [iso(NOW_MS + DAY)]  # once, not every run
    assert state.vehicle(integration, 1)["cursor"] == NOW_MS + DAY


@pytest.mark.asyncio
async def test_a_cursor_just_past_now_is_kept_as_clocks_may_differ(api, state, sent, warnings, integration,
                                                                    caplog):
    api.add_vehicle(1)
    await state.set_state(str(integration.id), "pull_observations", {"cursor": NOW_MS + 10 * MINUTE},
                          source_id="vehicle:1")
    await pull(integration)
    assert api.history_requests == [(1, NOW_MS, NOW_MS)]  # read from now: nothing sent again
    assert state.vehicle(integration, 1) == {"cursor": NOW_MS + 10 * MINUTE}
    assert "Ignored vehicle" not in caplog.text


@pytest.mark.asyncio
async def test_a_damaged_cursor_is_cleared_so_it_is_logged_once(api, state, sent, warnings, integration, caplog):
    api.add_vehicle(1)  # parked: nothing to send, so no cursor is saved over the damaged one
    await state.set_state(str(integration.id), "pull_observations", {"cursor": NOW_MS + 365 * DAY},
                          source_id="vehicle:1")
    await pull(integration)
    assert "Ignored vehicle" in caplog.text
    assert "cursor" not in state.vehicle(integration, 1)

    caplog.clear()
    api.now += 600
    await pull(integration)
    assert "Ignored vehicle" not in caplog.text


@pytest.mark.asyncio
async def test_points_are_sent_oldest_first(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    stamp = NOW_MS - 60 * MINUTE
    api.raw[1] = [{"point": f"{stamp + 2 * MINUTE} -25.9 32.6"}, {"point": f"{stamp} -25.9 32.6"},
                  {"point": f"{stamp + MINUTE} -25.9 32.6"}]
    await pull(integration)
    assert sent_times(sent) == [iso(stamp), iso(stamp + MINUTE), iso(stamp + 2 * MINUTE)]


def test_batches_never_split_the_points_that_share_a_time(mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    point = lambda ms: handlers.Point(recorded_at=None, timestamp_ms=ms, latitude=1, longitude=1, details={})
    batches = list(handlers._batches([point(1), point(2), point(2), point(3), point(4)]))
    # A batch of 2 would end between the two points at 2; it runs on to keep them together.
    assert [[p.timestamp_ms for p in batch] for batch in batches] == [[1, 2, 2], [3, 4]]


# Dropped points: counts in the result, never warnings

@pytest.mark.asyncio
async def test_unusable_positions_and_repeats_are_counted_not_sent(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    t = NOW_MS - 60 * MINUTE
    api.raw[1] = [
        {"point": f"{t} 0 0 40 55 180 9"},              # (0, 0)
        {"point": f"{t + 1} -25.9 181"},                # v1 sent it (its schema allowed lon up to 360)
        {"point": f"{t + 2} 91 32.6"},                  # v1 stopped the run on it
        {"point": f"{t + 3} -25.9 32.6"},
        {"point": f"{t + 3} -25.9 32.6"},               # the same point twice
        {"point": f"{t + 4} -25.8 32.6"},
    ]

    result = await pull(integration)

    assert sent_times(sent) == [iso(t + 3), iso(t + 4)]
    assert result["dropped"] == {"zero_position": 1, "out_of_range": 2, "at_or_before_cursor": 0, "duplicate": 1,
                                 "in_the_future": 0}
    assert titles(warnings) == []


@pytest.mark.asyncio
async def test_unreadable_track_data_is_skipped_and_reported_once_a_day(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.raw[1] = [{"point": f"{NOW_MS - MINUTE} -25.9 32.6"}, {"stop": "unknown"}, {"point": "1 2"}]

    result = await pull(integration)

    assert len(observations(sent)) == 1
    assert result["unreadable_track_items"] == 2
    [data] = warning_data(warnings, "Gestfrota sent 2 track items v2 couldn't read")
    assert data["by_vehicle"] == {"Vehicle 1": 2} and data["sample"] == "1 2"

    # The same again 10 minutes later, and every 10 minutes after: no more rows that day.
    warnings.reset_mock()
    for _ in range(5):
        api.now += 600
        await pull(integration)
    assert titles(warnings) == []

    # A tenfold jump is reported at once.
    api.raw[1] = [{"bad": i} for i in range(20)]
    api.now += 600
    await pull(integration)
    assert len(warning_data(warnings, "Gestfrota sent 20 track items")) == 1

    # And the next day, again.
    warnings.reset_mock()
    api.now += 24 * 3600
    await pull(integration)
    assert len(warning_data(warnings, "Gestfrota sent 20 track items")) == 1


# Authentication

@pytest.mark.asyncio
async def test_the_token_is_reused_across_runs(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    await pull(integration)
    api.now += 3600
    await pull(integration)
    assert api.logins == 1


@pytest.mark.asyncio
async def test_a_token_older_than_a_day_is_not_used(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    await pull(integration)
    api.now += 25 * 3600
    await pull(integration)
    assert api.logins == 2


@pytest.mark.asyncio
async def test_an_expired_token_is_replaced_within_the_run(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - MINUTE)
    await pull(integration)
    api.expire_tokens()
    api.add_point(1, NOW_MS + 5 * MINUTE)
    api.now += 600
    sent.reset_mock()

    await pull(integration)

    assert api.logins == 2
    assert len(observations(sent)) == 1


@pytest.mark.asyncio
async def test_wrong_credentials_fail_the_run_without_leaking_them(api, state, sent, warnings, integration, caplog):
    api.add_vehicle(1)
    api.refuse_login = True
    caplog.set_level(logging.DEBUG)

    with pytest.raises(IntegrationAuthError):
        await pull(integration)

    assert observations(sent) == []
    assert "s3cret" not in caplog.text
    assert all("s3cret" not in json.dumps(call.kwargs, default=str) for call in warnings.call_args_list)


@pytest.mark.asyncio
async def test_no_token_or_password_appears_in_the_logs(api, state, sent, warnings, integration, caplog):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.fail(2, 500)
    caplog.set_level(logging.DEBUG)
    await pull(integration)
    assert "s3cret" not in caplog.text and "tok-1" not in caplog.text


# Failures

@pytest.mark.asyncio
async def test_a_vehicle_list_the_account_may_not_read_fails_the_run(api, state, sent, warnings, integration):
    api.fail("Objects", 403)
    with pytest.raises(IntegrationAuthError, match="may not list its vehicles"):
        await pull(integration)


@pytest.mark.asyncio
@pytest.mark.parametrize("failing", ["Objects", 1])
async def test_an_unreachable_gestfrota_fails_the_run(api, state, sent, warnings, integration, failing):
    # Can't connect at all, even partway through: Gestfrota itself is down, so the run stops rather than
    # skipping vehicle after vehicle.
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.fail(failing, httpx.ConnectError("refused"))
    with pytest.raises(IntegrationConnectionError):
        await pull(integration)


@pytest.mark.asyncio
async def test_one_vehicle_failing_does_not_stop_the_others(api, state, sent, warnings, integration):
    for object_id in (1, 2, 3):
        api.add_vehicle(object_id)
        api.add_point(object_id, NOW_MS - MINUTE)
    await state.set_state(str(integration.id), "pull_observations", {"cursor": NOW_MS - DAY}, source_id="vehicle:2")
    api.fail(2, 500)

    result = await pull(integration)

    assert {o["source"] for o in observations(sent)} == {"356000000000001", "356000000000003"}
    assert result["vehicles_skipped"] == 1
    [data] = warning_data(warnings, "Could not read 1 vehicle this run")
    assert data["errors"] == [{"error": "Gestfrota rejected the track request: HTTP 500", "status_code": 500,
                               "vehicles": ["Vehicle 2"]}]
    assert len(titles(warnings)) == 1
    assert state.vehicle(integration, 2)["cursor"] == NOW_MS - DAY  # not moved: read again next run
    assert state.vehicle(integration, 2)["failures"] == 1


@pytest.mark.asyncio
async def test_many_failing_vehicles_make_one_row(api, state, sent, warnings, integration):
    for object_id in range(1, 41):
        api.add_vehicle(object_id)
        if object_id <= 30:
            api.fail(object_id, 500)
    await pull(integration)
    assert len(titles(warnings)) == 1
    [data] = warning_data(warnings, "Could not read 30 vehicles this run")
    assert len(data["errors"][0]["vehicles"]) == 30


@pytest.mark.asyncio
async def test_a_vehicle_that_keeps_failing_moves_to_a_daily_report(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.fail(2, 500)
    for _ in range(3):
        await pull(integration)
        api.now += 600
    assert titles(warnings) == ["Could not read 1 vehicle this run; they are read again next run: "
                                "Gestfrota rejected the track request: HTTP 500"] * 3
    warnings.reset_mock()

    await pull(integration)  # the 4th run in a row
    assert titles(warnings) == ["1 vehicle can't be pulled"]
    [data] = warning_data(warnings, "1 vehicle can't be pulled")
    assert data["vehicles"][0]["vehicle"] == "Vehicle 2"
    assert data["vehicles"][0]["failing_since"] == "2026-12-11T12:00:00Z"

    warnings.reset_mock()
    for _ in range(10):  # the rest of the day
        api.now += 600
        await pull(integration)
    assert titles(warnings) == []

    state.expire_reports()
    api.now += 600
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled"]

    # Once read again, its count starts over.
    api.failures.clear()
    api.now += 600
    await pull(integration)
    assert "failures" not in state.vehicle(integration, 2)
    api.fail(2, 500)
    warnings.reset_mock()
    api.now += 600
    await pull(integration)
    assert titles(warnings)[0].startswith("Could not read 1 vehicle this run")


@pytest.mark.asyncio
@pytest.mark.parametrize("status, reason", [
    (403, "Gestfrota refuses to give its track"),
    (404, "Gestfrota answers that it doesn't know this vehicle (HTTP 404)"),
])
async def test_a_vehicle_whose_track_is_refused_or_unknown_is_reported_daily_at_once(api, state, sent, warnings,
                                                                                  integration, status, reason):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.fail(2, status)
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled"]
    [data] = warning_data(warnings, "1 vehicle can't be pulled")
    assert data["vehicles"][0]["reason"] == reason
    warnings.reset_mock()
    api.now += 600
    await pull(integration)
    assert titles(warnings) == []


@pytest.mark.asyncio
async def test_a_vehicle_without_an_imei_is_skipped_and_reported_once_a_day(api, state, sent, warnings,
                                                                          integration):
    api.add_vehicle(1)
    api.add_vehicle(2, imei=None)
    api.add_point(1, NOW_MS - MINUTE)
    api.add_point(2, NOW_MS - MINUTE)

    result = await pull(integration)

    assert {o["source"] for o in observations(sent)} == {"356000000000001"}  # never "None"
    assert result["vehicles_skipped"] == 1
    [data] = warning_data(warnings, "1 vehicle can't be pulled")
    assert data["vehicles"] == [{"vehicle": "Vehicle 2",
                                 "reason": "no IMEI in Gestfrota, so its positions have no device to go to"}]
    assert (2, NOW_MS - 4 * DAY, NOW_MS) not in api.history_requests

    warnings.reset_mock()
    for _ in range(143):  # every 10 minutes for the rest of 24 hours
        api.now += 600
        await pull(integration)
    assert titles(warnings) == []


@pytest.mark.asyncio
async def test_a_newly_broken_vehicle_is_reported_at_once(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2, imei=None)
    api.add_vehicle(3)
    await pull(integration)
    warnings.reset_mock()
    api.vehicles[2]["main"]["imei"] = None
    api.now += 3600

    await pull(integration)

    assert titles(warnings) == ["1 vehicle can't be pulled; 1 more were reported in the last 24 h"]
    [data] = warning_data(warnings, "1 vehicle can't be pulled")
    assert [v["vehicle"] for v in data["vehicles"]] == ["Vehicle 3"]


@pytest.mark.asyncio
async def test_every_vehicle_failing_fails_the_run_after_reporting_them(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2, imei=None)
    api.fail(1, 500)
    with pytest.raises(IntegrationBadResponseError, match="Every vehicle this run reached failed"):
        await pull(integration)
    assert len(titles(warnings)) == 2


@pytest.mark.asyncio
async def test_a_transient_failure_is_retried(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - MINUTE)
    api.fail(1, httpx.ReadTimeout("slow"), None)
    await pull(integration)
    assert len(observations(sent)) == 1 and titles(warnings) == []


@pytest.mark.asyncio
async def test_at_most_three_warnings_a_run(api, state, sent, warnings, integration):
    for object_id in range(1, 201):
        api.add_vehicle(object_id, imei=None if object_id % 4 == 0 else "__default__")
        if object_id % 4 == 1:
            api.fail(object_id, 500)
        elif object_id % 4 == 2:
            api.fail(object_id, 403)
        else:
            api.raw[object_id] = [{"point": "bad"}] * 50 + [{"point": f"{NOW_MS - MINUTE} -25.9 32.6"}]

    result = await pull(integration)

    assert result["unreadable_track_items"] == 50 * 50
    assert len(titles(warnings)) == 3
    assert [t.split(" ")[0] for t in titles(warnings)] == ["Could", "100", "Gestfrota"]


# Reporting under trouble

@pytest.mark.asyncio
async def test_a_report_that_could_not_be_published_is_sent_next_run(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2, imei=None)
    warnings.side_effect = [RuntimeError("pubsub down")]
    await pull(integration)
    warnings.side_effect = None
    warnings.reset_mock()
    api.now += 600
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled"]


@pytest.mark.asyncio
async def test_redis_trouble_reports_rather_than_hides(api, state, sent, warnings, integration, mocker):
    api.add_vehicle(1)
    api.add_vehicle(2, imei=None)
    await pull(integration)
    warnings.reset_mock()
    real_get = state.get_state

    async def slow_for_reports(integration_id, action_id, source_id="no-source"):
        if source_id.startswith(handlers.REPORTED_SOURCE_ID):
            await asyncio.sleep(10)
        return await real_get(integration_id, action_id, source_id)

    mocker.patch.object(state, "get_state", side_effect=slow_for_reports)
    mocker.patch.object(handlers, "REPORT_STATE_TIMEOUT_SECONDS", 0.01)
    api.now += 600
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled"]


# Sending to Gundi

def gundi_error(status):
    return GundiAPIError(status, "rejected")


@pytest.mark.asyncio
async def test_an_observation_gundi_rejects_alone_is_skipped(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    for minute in (3, 2, 1):
        api.add_point(1, NOW_MS - minute * MINUTE)
    bad = iso(NOW_MS - 2 * MINUTE)

    async def gundi(observations, **kwargs):
        if any(o["recorded_at"] == bad for o in observations):
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    result = await pull(integration)
    assert result["observations_sent"] == 2 and result["observations_rejected"] == 1
    assert state.vehicle(integration, 1)["cursor"] == NOW_MS - MINUTE


@pytest.mark.asyncio
async def test_a_batch_gundi_rejects_whole_is_sent_again_next_run(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - MINUTE)
    api.add_point(2, NOW_MS - MINUTE)

    async def gundi(observations, **kwargs):
        if observations[0]["source"] == "356000000000001":
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    await pull(integration)
    assert "cursor" not in state.vehicle(integration, 1)
    assert titles(warnings)[0].startswith("Could not read 1 vehicle this run")


@pytest.mark.asyncio
async def test_a_gundi_failure_for_every_vehicle_ends_the_run(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - MINUTE)
    sent.side_effect = gundi_error(401)
    with pytest.raises(GundiAPIError):
        await pull(integration)


# Time and overlap

@pytest.mark.asyncio
async def test_a_slow_run_does_not_overlap_the_next(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    await state.set_if_absent(str(integration.id), "pull_observations", ttl_seconds=600,
                              source_id=handlers.RUN_LOCK_SOURCE_ID)
    result = await pull(integration)
    assert "skipped" in result and api.history_requests == []


@pytest.mark.asyncio
async def test_the_lock_is_released_after_a_run(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    await pull(integration)
    assert (str(integration.id), "pull_observations", handlers.RUN_LOCK_SOURCE_ID) not in state.values


@pytest.mark.asyncio
async def test_an_ephemeral_run_pulls_although_its_lock_cant_be_taken(api, state, sent, warnings, integration,
                                                                     mocker):
    # On the ephemeral path the state manager writes nothing, so set_if_absent answers False.
    mocker.patch.object(state, "set_if_absent", new_callable=AsyncMock, return_value=False)
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - 10 * MINUTE)
    token = ephemeral_run.set(True)
    try:
        result = await pull(integration)
    finally:
        ephemeral_run.reset(token)
    assert "skipped" not in result
    assert result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_vehicles_left_when_time_runs_out_go_first_next_run(api, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    for object_id in (1, 2, 3):
        api.add_vehicle(object_id)
        api.add_point(object_id, NOW_MS - MINUTE)
    api.time_runs_out_after = 1

    result = await pull(integration)

    assert {o["source"] for o in observations(sent)} == {"356000000000001"}  # read in time, so still sent
    assert result["vehicles_left_for_next_run"] == 2
    assert titles(warnings) == []  # counts, not rows
    api.history_requests.clear()
    api.clock, api.time_runs_out_after = 0.0, None
    await pull(integration)
    assert [r[0] for r in api.history_requests] == [2, 3, 1]


@pytest.mark.asyncio
async def test_vehicles_sharing_a_name_are_told_apart(api, state, sent, warnings, integration):
    api.add_vehicle(1, name="Truck", imei=None)
    api.add_vehicle(2, name="Truck", imei=None)
    await pull(integration)
    [data] = warning_data(warnings, "2 vehicles can't be pulled")
    assert sorted(v["vehicle"] for v in data["vehicles"]) == ["Truck (Gestfrota id 1)", "Truck (Gestfrota id 2)"]


@pytest.mark.asyncio
async def test_an_account_whose_vehicles_all_lack_an_imei_does_not_fail_every_run(api, state, sent, warnings,
                                                                                 integration, activity):
    api.add_vehicle(1, imei=None)
    result = await pull(integration)  # no error: the daily warning says what to fix
    assert result["vehicles_skipped"] == 1
    assert titles(warnings) == ["1 vehicle can't be pulled"]


@pytest.mark.asyncio
async def test_a_lone_point_gundi_keeps_rejecting_is_skipped_after_a_day(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2)  # healthy, so the run itself doesn't fail
    api.add_point(1, NOW_MS - MINUTE)

    async def gundi(observations, **kwargs):
        if any(o["recorded_at"] == iso(NOW_MS - MINUTE) for o in observations):
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    await pull(integration)
    assert "cursor" not in state.vehicle(integration, 1)
    assert state.vehicle(integration, 1)["held_since"] == NOW
    assert state.vehicle(integration, 1)["held_through"] == NOW_MS - MINUTE

    # Held for under a day: sent again each run, the cursor still before it.
    api.now += 12 * 3600
    await pull(integration)
    assert "cursor" not in state.vehicle(integration, 1)

    # After a day it's skipped, and the vehicle's newer points flow again.
    api.now += 12 * 3600
    api.add_point(1, NOW_MS + 24 * 3600 * 1000 - MINUTE)
    result = await pull(integration)
    assert result["observations_rejected"] == 1 and result["observations_sent"] == 1
    assert state.vehicle(integration, 1)["cursor"] == NOW_MS + 24 * 3600 * 1000 - MINUTE
    assert "held_since" not in state.vehicle(integration, 1)


DAY_MS = 24 * 3600 * 1000


async def hold_a_lone_point_for_a_day(api, state, sent, integration, mocker, refuse_fresh=False):
    """Vehicle 1's lone point is held, then a day later it comes back with a fresh point, and the split budget
    is spent, so Gundi's refusal can't be narrowed down (gundi-integration-gestfrota#1, review)."""
    api.add_vehicle(1)
    api.add_vehicle(2)  # healthy, so the run itself doesn't fail
    api.add_point(1, NOW_MS - MINUTE)
    bad = {iso(NOW_MS - MINUTE)} | ({iso(NOW_MS + DAY_MS - MINUTE)} if refuse_fresh else set())

    async def gundi(observations, **kwargs):
        if any(o["recorded_at"] in bad for o in observations):
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    await pull(integration)
    assert state.vehicle(integration, 1)["held_since"] == NOW

    api.now += 24 * 3600
    api.add_point(1, NOW_MS + DAY_MS - MINUTE)
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 0)
    return await pull(integration)


@pytest.mark.asyncio
async def test_an_expired_hold_skips_only_the_held_points_not_fresh_ones_sent_with_them(
        api, state, sent, warnings, integration, mocker):
    result = await hold_a_lone_point_for_a_day(api, state, sent, integration, mocker)
    # The held point is skipped; the fresh one, never held, is sent in the same run.
    assert result["observations_rejected"] == 1 and result["observations_sent"] == 1
    saved = state.vehicle(integration, 1)
    assert saved["cursor"] == NOW_MS + DAY_MS - MINUTE
    assert "held_since" not in saved and "held_through" not in saved
    assert iso(NOW_MS + DAY_MS - MINUTE) in [o["recorded_at"] for call in sent.call_args_list
                                             for o in call.kwargs["observations"]]


@pytest.mark.asyncio
async def test_fresh_points_refused_after_an_expired_hold_get_their_own_hold(
        api, state, sent, warnings, integration, mocker):
    result = await hold_a_lone_point_for_a_day(api, state, sent, integration, mocker, refuse_fresh=True)
    # Only the held point is skipped. The fresh one isn't counted as rejected or passed by the cursor: it is
    # held from now, for its own 24 h.
    assert result["observations_rejected"] == 1
    saved = state.vehicle(integration, 1)
    assert saved["cursor"] == NOW_MS - MINUTE
    assert saved["held_since"] == NOW + 24 * 3600 and saved["held_through"] == NOW_MS + DAY_MS - MINUTE


@pytest.mark.asyncio
@pytest.mark.parametrize("damaged", ["2026-12-01", None, True])
async def test_an_expired_hold_without_a_usable_held_through_skips_the_whole_batch(
        api, state, sent, warnings, integration, mocker, damaged):
    """No record of where the held points end: the batch is taken as held, so the vehicle can't stay stuck."""
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - 2 * MINUTE)
    api.add_point(1, NOW_MS - MINUTE)
    await state.set_state(str(integration.id), "pull_observations",
                          {"held_since": NOW - 24 * 3600, "held_through": damaged}, source_id="vehicle:1")

    async def gundi(observations, **kwargs):
        if observations[0]["source"] == "356000000000001":
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 0)
    result = await pull(integration)
    assert result["observations_rejected"] == 2
    saved = state.vehicle(integration, 1)
    assert saved["cursor"] == NOW_MS - MINUTE and "held_since" not in saved and "held_through" not in saved


async def expire_a_hold(api, state, sent, integration, mocker, held_through, refused, points, split_budget=2):
    """Vehicle 1 held for a day through `held_through`, its points sent as one batch in one request (split in
    halves while the budget lasts), Gundi refusing any request holding a point at a time in `refused`."""
    api.add_vehicle(1)
    api.add_vehicle(2)  # healthy, so the run itself doesn't fail
    for ms, lat in points:
        api.add_point(1, ms, lat=lat)
    await state.set_state(str(integration.id), "pull_observations",
                          {"held_since": NOW - 24 * 3600, "held_through": held_through}, source_id="vehicle:1")
    refused_times = {iso(ms) for ms in refused}

    async def gundi(observations, **kwargs):
        if observations[0]["source"] == "356000000000001" and any(
                o["recorded_at"] in refused_times for o in observations):
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    one_batch(mocker, size=len(points))
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", split_budget)
    return await pull(integration)


A, B, C, D = (NOW_MS - minutes * MINUTE for minutes in (4, 3, 2, 1))
# a, b1 and b2 (sharing a time), c: Gundi takes [a, b1] and refuses [b2, c], with no budget left to split it.
SHARED = [(A, -25.9), (B, -25.8), (B, -25.7), (C, -25.6)]


@pytest.mark.asyncio
@pytest.mark.parametrize("held_through, cursor, sent_count, rejected, held_again", [
    (A, A, 1, 0, True),   # only a was held: b1 is sent again with b2 (never split from it) and c, and held
    (B, B, 2, 1, True),   # a and b were held: b2 is skipped; c, never held, is sent again and held alone
    (C, C, 2, 2, False),  # everything was held: b2 and c are skipped
])
async def test_an_expired_hold_keeps_what_gundi_took_and_skips_only_the_held_points(
        api, state, sent, warnings, integration, mocker, held_through, cursor, sent_count, rejected, held_again):
    result = await expire_a_hold(api, state, sent, integration, mocker, held_through, refused=[C], points=SHARED)
    assert result["observations_sent"] == sent_count and result["observations_rejected"] == rejected
    saved = state.vehicle(integration, 1)
    assert saved["cursor"] == cursor
    if held_again:
        assert saved["held_since"] == NOW and saved["held_through"] == C
    else:
        assert "held_since" not in saved and "held_through" not in saved


@pytest.mark.asyncio
async def test_an_expired_hold_keeps_fresh_points_gundi_accepted_past_the_held_ones(
        api, state, sent, warnings, integration, mocker):
    points = [(A, -25.9), (B, -25.8), (C, -25.7), (D, -25.6)]
    result = await expire_a_hold(api, state, sent, integration, mocker, held_through=A, refused=[C, D],
                                 points=points)
    # Gundi took a and b before refusing [c, d]: b isn't sent again, and c and d are held in turn.
    assert result["observations_sent"] == 2 and result["observations_rejected"] == 0
    saved = state.vehicle(integration, 1)
    assert saved["cursor"] == B and saved["held_since"] == NOW and saved["held_through"] == D


@pytest.mark.asyncio
async def test_fresh_points_refused_one_by_one_after_an_expired_hold_are_held_not_skipped(
        api, state, sent, warnings, integration, mocker):
    """Refused throughout, even one by one, may be Gundi's fault: the fresh points get their own hold."""
    points = [(A, -25.9), (B, -25.8), (C, -25.7)]
    result = await expire_a_hold(api, state, sent, integration, mocker, held_through=A, refused=[A, B, C],
                                 points=points, split_budget=50)
    assert result["observations_sent"] == 0 and result["observations_rejected"] == 1
    saved = state.vehicle(integration, 1)
    assert saved["cursor"] == A and saved["held_since"] == NOW and saved["held_through"] == C


@pytest.mark.asyncio
async def test_a_hold_is_forgotten_once_the_vehicle_is_read_with_nothing_held(api, state, sent, warnings,
                                                                              integration):
    api.add_vehicle(1)
    await state.set_state(str(integration.id), "pull_observations",
                          {"held_since": NOW - 3600, "held_through": A, "cursor": A}, source_id="vehicle:1")
    await pull(integration)
    saved = state.vehicle(integration, 1)
    assert "held_since" not in saved and "held_through" not in saved


@pytest.mark.asyncio
async def test_a_rejected_request_that_cant_be_split_further_is_held_not_dropped(api, state, sent, warnings,
                                                                               integration, mocker):
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 0)
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    api.add_vehicle(1)
    api.add_vehicle(2)  # healthy, so the run itself doesn't fail
    for minute in (4, 3, 2, 1):
        api.add_point(1, NOW_MS - minute * MINUTE)
    calls = []

    async def gundi(observations, **kwargs):
        calls.append(len(observations))
        if len(calls) == 2:  # the second request of vehicle 1's batch holds a bad point
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    mocker.patch.object(handlers, "_batches", lambda points: iter([points] if points else []))  # 1 batch, 2 requests

    result = await pull(integration)

    # The second request's good point isn't taken as bad data: nothing is skipped. What Gundi took before the
    # batch was held is kept, so only the rest is sent again.
    assert result["observations_rejected"] == 0
    assert result["observations_sent"] == 2
    assert state.vehicle(integration, 1)["cursor"] == NOW_MS - 3 * MINUTE
    assert state.vehicle(integration, 1)["held_since"] == NOW


# Keeping duplicates down (the team's ask, 2026-12-11: EarthRanger and Gundi drop them, but fewer is better)

def one_batch(mocker, size=2):
    """Points sent as one batch, posted in requests of `size`."""
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", size)
    mocker.patch.object(handlers, "_batches", lambda points: iter([points] if points else []))


@pytest.mark.asyncio
async def test_time_running_out_mid_batch_keeps_what_gundi_accepted(api, state, sent, warnings, integration,
                                                                    mocker):
    one_batch(mocker)
    api.add_vehicle(1)
    stamps = [NOW_MS - m * MINUTE for m in (4, 3, 2, 1)]
    for stamp in stamps:
        api.add_point(1, stamp)

    async def gundi(observations, **kwargs):
        api.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME - handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS + 1  # send-by passes once the first request is in
        return {}

    sent.side_effect = gundi
    result = await pull(integration)

    assert result["observations_sent"] == 2
    assert state.vehicle(integration, 1)["cursor"] == stamps[1]

    sent.side_effect, api.clock = None, 0.0
    sent.reset_mock()
    api.now += 600
    await pull(integration)
    assert sent_times(sent) == [iso(stamps[2]), iso(stamps[3])]  # only the part not sent before


@pytest.mark.asyncio
async def test_time_running_out_mid_batch_never_splits_a_time(api, state, sent, warnings, integration, mocker):
    one_batch(mocker)
    api.add_vehicle(1)
    t = NOW_MS - 10 * MINUTE
    # Requests of 2: [t, t+1], [t+1 elsewhere, t+2]. Only t is wholly sent when time runs out.
    api.raw[1] = [{"point": f"{t} -25.9 32.6"}, {"point": f"{t + MINUTE} -25.9 32.6"},
                  {"point": f"{t + MINUTE} -25.8 32.6"}, {"point": f"{t + 2 * MINUTE} -25.9 32.6"}]

    async def gundi(observations, **kwargs):
        api.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME - handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS + 1
        return {}

    sent.side_effect = gundi
    await pull(integration)
    assert state.vehicle(integration, 1)["cursor"] == t


@pytest.mark.asyncio
async def test_a_batch_being_sent_when_another_vehicle_ends_the_run_keeps_its_cursor(api, state, sent, warnings,
                                                                                     integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - MINUTE)
    api.fail(2, 429)  # Gestfrota rate limits the run: every vehicle would be refused, so the run stops

    async def slow_gundi(observations, **kwargs):
        # Still sending vehicle 1's batch when vehicle 2's error (after its retries) ends the run.
        for _ in range(2000):
            if sum(1 for request in api.history_requests if request[0] == 2) >= 3:
                break
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.02)
        return {}

    sent.side_effect = slow_gundi
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)

    assert state.vehicle(integration, 1)["cursor"] == NOW_MS - MINUTE  # not sent again next run


# Second review (2026-12-11)

@pytest.mark.asyncio
async def test_a_cut_off_batch_counts_only_what_it_keeps(api, state, sent, warnings, integration, mocker):
    one_batch(mocker)
    api.add_vehicle(1)
    t = NOW_MS - 10 * MINUTE
    api.raw[1] = [{"point": f"{t} -25.9 32.6"}, {"point": f"{t + MINUTE} -25.9 32.6"},
                  {"point": f"{t + MINUTE} -25.8 32.6"}, {"point": f"{t + 2 * MINUTE} -25.9 32.6"}]

    async def gundi(observations, **kwargs):
        api.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME - handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS + 1
        return {}

    sent.side_effect = gundi
    result = await pull(integration)
    # Gundi took 2, but the point at t + 1 min is read and sent again next run with its twin, so only t counts.
    assert result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_a_batch_held_after_its_worker_was_cancelled_is_still_recorded(api, state, sent, warnings,
                                                                           integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - MINUTE)
    api.fail(2, 429)

    async def gundi(observations, **kwargs):
        for _ in range(2000):
            if sum(1 for request in api.history_requests if request[0] == 2) >= 3:
                break
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.02)
        raise gundi_error(422)  # vehicle 1's lone point, rejected after vehicle 2's error ended the run

    sent.side_effect = gundi
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)

    saved = state.vehicle(integration, 1)
    assert saved["held_since"] == NOW and saved["failures"] == 1
    assert any(t.startswith("Could not read 1 vehicle this run") for t in titles(warnings))


@pytest.mark.asyncio
async def test_a_damaged_held_since_is_replaced(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - MINUTE)
    await state.set_state(str(integration.id), "pull_observations", {"held_since": "2026-12-01"},
                          source_id="vehicle:1")
    async def gundi(observations, **kwargs):
        if observations[0]["source"] == "356000000000001":
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    await pull(integration)
    assert state.vehicle(integration, 1)["held_since"] == NOW  # so its 24 h can run out


@pytest.mark.asyncio
async def test_every_vehicle_refused_is_an_access_error_not_a_bad_response(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.fail(1, 403)
    with pytest.raises(IntegrationAuthError, match="refuses the track of every vehicle"):
        await pull(integration)


@pytest.mark.asyncio
async def test_every_vehicle_unknown_to_gestfrota_is_a_bad_response_not_an_access_error(api, state, sent, warnings,
                                                                                      integration):
    api.add_vehicle(1)
    api.fail(1, 404)
    with pytest.raises(IntegrationBadResponseError, match="HTTP 404 for the track of every vehicle") as raised:
        await pull(integration)
    assert not isinstance(raised.value, IntegrationAuthError)
    assert raised.value.status_code == 404


@pytest.mark.asyncio
async def test_every_vehicle_rejected_by_gundi_does_not_blame_gestfrota(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - MINUTE)
    sent.side_effect = gundi_error(422)
    with pytest.raises(IntegrationError, match="Gundi rejected the observations of every vehicle") as error:
        await pull(integration)
    assert not isinstance(error.value, (IntegrationBadResponseError, IntegrationAuthError))


@pytest.mark.asyncio
async def test_a_report_that_fails_does_not_fail_the_run(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.raw[1] = [{"bad": 1}, {"point": f"{NOW_MS - MINUTE} -25.9 32.6"}]
    await state.set_state(str(integration.id), "pull_observations", [1, 2],  # damaged
                          source_id=handlers.UNREADABLE_REPORT_SOURCE_ID)
    result = await pull(integration)
    assert result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_the_token_cache_key_leaves_the_password_out(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    await pull(integration)
    keys = [key[2] for key in state.values if key[1] == handlers.TOKEN_ACTION_ID]
    other_password = handlers._Session("x", handlers.Credentials(ENDPOINT, "fleet1", SecretStr("different")))
    assert keys == [other_password.cache_key]


# Third review (2026-12-11)

@pytest.mark.asyncio
async def test_the_vehicle_list_refused_with_401_after_a_fresh_login_is_an_access_error(api, state, sent,
                                                                                      warnings, integration):
    api.add_vehicle(1)
    api.fail("Objects", 401)
    with pytest.raises(IntegrationAuthError, match=r"may not list its vehicles \(HTTP 401\)"):
        await pull(integration)


@pytest.mark.asyncio
@pytest.mark.parametrize("token", [123, ["tok-1"], "  ", None])
async def test_a_saved_token_that_isnt_text_is_not_sent(api, state, sent, warnings, integration, token):
    api.add_vehicle(1)
    await pull(integration)
    for key in [k for k in state.values if k[1] == handlers.TOKEN_ACTION_ID]:
        state.values[key] = {"token": token, "issued_at": NOW}
    api.now += 600

    await pull(integration)

    assert api.unauthorized == 0  # logged in rather than sending it
    assert api.logins == 2


@pytest.mark.asyncio
async def test_a_token_that_cant_be_saved_does_not_fail_the_run(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - MINUTE)
    set_state = state.set_state

    async def failing_for_tokens(integration_id, action_id, value, source_id="no-source"):
        if action_id == handlers.TOKEN_ACTION_ID:
            raise ConnectionError("Redis is unavailable")
        await set_state(integration_id, action_id, value, source_id=source_id)

    state.set_state = failing_for_tokens
    result = await pull(integration)
    assert result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_a_split_send_failing_after_gundi_took_its_first_half_keeps_that_half(api, state, sent, warnings,
                                                                                   integration, mocker):
    one_batch(mocker, size=4)
    api.add_vehicle(1)
    stamps = [NOW_MS - m * MINUTE for m in (4, 3, 2, 1)]
    for stamp in stamps:
        api.add_point(1, stamp)
    # The batch is rejected and split; Gundi takes the first half, then fails on the second.
    sent.side_effect = [gundi_error(422), {}, gundi_error(503)]

    with pytest.raises(Exception):
        await pull(integration)
    assert state.vehicle(integration, 1)["cursor"] == stamps[1]

    sent.side_effect = None
    sent.reset_mock()
    api.now += 600
    await pull(integration)
    assert sent_times(sent) == [iso(stamps[2]), iso(stamps[3])]  # only the half Gundi didn't take


@pytest.mark.asyncio
async def test_a_batch_held_while_its_cancelled_worker_unwinds_is_still_recorded(api, state, sent, warnings,
                                                                                integration, mocker):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - MINUTE)
    api.fail(2, 429)  # ends the run while vehicle 1's batch is with Gundi
    release = asyncio.Event()

    async def gundi(observations, **kwargs):
        await release.wait()
        raise gundi_error(422)  # vehicle 1's lone point: the batch is held

    pull_vehicle = handlers._ObservationsPuller.pull_vehicle

    async def unwinding_slowly(self, vehicle):
        try:
            await pull_vehicle(self, vehicle)
        except asyncio.CancelledError:
            # The batch ends while its cancelled worker is still unwinding, before run() looks for it.
            release.set()
            for _ in range(20):
                await asyncio.sleep(0)
            raise

    sent.side_effect = gundi
    mocker.patch.object(handlers._ObservationsPuller, "pull_vehicle", unwinding_slowly)
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)

    saved = state.vehicle(integration, 1)
    assert saved["held_since"] == NOW and saved["failures"] == 1


# Fourth review (2026-12-11)

@pytest.mark.asyncio
async def test_a_failing_redis_write_for_one_vehicle_does_not_end_the_run(api, state, sent, warnings,
                                                                        integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - MINUTE)
    api.add_point(2, NOW_MS - MINUTE)
    # Vehicle 1 failed last run, so this run clears its failure count; then its writes fail.
    await state.set_state(str(integration.id), "pull_observations", {"failures": 1, "failing_since": NOW - 600},
                          source_id="vehicle:1")
    set_state = state.set_state

    async def failing_for_vehicle_1(integration_id, action_id, value, source_id="no-source"):
        if source_id == "vehicle:1":
            raise ConnectionError("Redis is unavailable")
        await set_state(integration_id, action_id, value, source_id=source_id)

    state.set_state = failing_for_vehicle_1
    result = await pull(integration)

    assert result["observations_sent"] == 2 and result["vehicles_skipped"] == 0


@pytest.mark.asyncio
async def test_a_held_batch_whose_cursor_cant_be_saved_fails_only_its_vehicle(api, state, sent, warnings,
                                                                            integration, mocker):
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 0)
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    one_batch(mocker)
    api.add_vehicle(1)
    api.add_vehicle(2)
    for minute in (4, 3, 2, 1):
        api.add_point(1, NOW_MS - minute * MINUTE)
    api.add_point(2, NOW_MS - MINUTE)
    calls = []

    async def gundi(observations, **kwargs):
        calls.append(len(observations))
        if len(calls) == 2:  # vehicle 1's second request: held, after Gundi took the first
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    set_state = state.set_state

    async def failing_for_vehicle_1(integration_id, action_id, value, source_id="no-source"):
        if source_id == "vehicle:1":
            raise ConnectionError("Redis is unavailable")
        await set_state(integration_id, action_id, value, source_id=source_id)

    state.set_state = failing_for_vehicle_1
    result = await pull(integration)

    assert result["vehicles_skipped"] == 1
    assert sent_times(sent, source="356000000000002") == [iso(NOW_MS - MINUTE)]


def test_an_api_root_httpx_cant_send_to_is_a_settings_error_and_not_retried():
    error = handlers.GestfrotaConnectionError(what="login", error=httpx.InvalidURL("Invalid port"))
    assert not handlers._is_retryable(error)
    assert isinstance(handlers._as_integration_error(error), handlers.IntegrationConfigurationError)
    assert handlers._is_retryable(handlers.GestfrotaConnectionError(what="login", error=httpx.ConnectError("x")))


@pytest.mark.asyncio
async def test_another_failure_of_a_batch_sent_as_the_run_ends_is_logged(api, state, sent, warnings, integration,
                                                                         mocker, caplog):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - MINUTE)
    api.fail(2, 429)  # ends the run while vehicle 1's batch is with Gundi
    release = asyncio.Event()

    async def gundi(observations, **kwargs):
        await release.wait()
        raise gundi_error(503)  # Gundi failing too: not the run's error, but not to be lost

    pull_vehicle = handlers._ObservationsPuller.pull_vehicle

    async def unwinding_slowly(self, vehicle):
        try:
            await pull_vehicle(self, vehicle)
        except asyncio.CancelledError:
            release.set()
            for _ in range(20):
                await asyncio.sleep(0)
            raise

    sent.side_effect = gundi
    mocker.patch.object(handlers._ObservationsPuller, "pull_vehicle", unwinding_slowly)
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)

    assert "Sending vehicle Vehicle 1's observations failed as the run was ending" in caplog.text


# Fifth review (2026-12-11)

@pytest.mark.asyncio
@pytest.mark.parametrize("held", [False, True])
async def test_a_vehicle_read_but_cut_off_by_time_is_no_longer_counted_as_failing_unless_a_batch_is_held(
        api, state, sent, warnings, integration, mocker, held):
    one_batch(mocker)
    api.add_vehicle(1)
    for minute in (4, 3, 2, 1):
        api.add_point(1, NOW_MS - minute * MINUTE)
    saved_before = {"failures": 3, "failing_since": NOW - 3600, "last_error": "HTTP 500"}
    if held:
        saved_before["held_since"] = NOW - 600
    await state.set_state(str(integration.id), "pull_observations", saved_before, source_id="vehicle:1")

    async def gundi(observations, **kwargs):
        api.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME - handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS + 1
        return {}

    sent.side_effect = gundi
    result = await pull(integration)

    assert result["vehicles_left_for_next_run"] == 1
    saved = state.vehicle(integration, 1)
    if held:
        # Gundi hasn't answered for the held batch again: its failures still count towards the daily report.
        assert saved["failures"] == 3 and saved["held_since"] == NOW - 600
    else:
        assert "failures" not in saved and "failing_since" not in saved and "last_error" not in saved

# The access token and HTTP 401 (cdip-integrations/gestfrota/design-token-and-401.md, scenarios A-I)
# Scenario A, a kept token that expired between runs, is test_an_expired_token_is_replaced_within_the_run.

def last_error(state, integration, object_id):
    return state.vehicle(integration, object_id).get("last_error", "")


@pytest.mark.asyncio
async def test_b_a_token_ended_mid_run_costs_one_login_however_many_requests_notice(api, state, sent, warnings,
                                                                                   integration):
    for object_id in (1, 2, 3, 4):
        api.add_vehicle(object_id)
        api.add_point(object_id, NOW_MS - MINUTE)
    api.tokens_end_at = {2}  # a login elsewhere (the portal's connection test, v1 during cutover)

    result = await pull(integration)

    assert result["vehicles_skipped"] == 0 and result["observations_sent"] == 4
    assert api.logins == 2


@pytest.mark.asyncio
async def test_b_requests_that_hit_the_dead_token_while_it_is_renewed_share_the_one_login(api, state, sent,
                                                                                        warnings, integration,
                                                                                        mocker):
    for object_id in (1, 2, 3, 4):
        api.add_vehicle(object_id)
        api.add_point(object_id, NOW_MS - MINUTE)
    await pull(integration)  # keeps a token, which the next run's vehicle list still uses
    for object_id in (1, 2, 3, 4):
        api.add_point(object_id, NOW_MS + 5 * MINUTE)
    api.now += 600
    login = client.login
    refused_before_login = []

    async def slow_login(*args, **kwargs):
        # The other workers send their requests, with the dead token, while this login is on its way.
        for _ in range(50):
            await asyncio.sleep(0)
        refused_before_login.append(api.unauthorized)
        return await login(*args, **kwargs)

    mocker.patch.object(handlers.client, "login", slow_login)
    sent.reset_mock()
    killed = []

    def ends_at_first_track(request):
        # A login elsewhere ends the token after the vehicle list: every vehicle's first request gets 401.
        if request.url.path == "/api/ObjectsHistory" and not killed:
            killed.append(True)
            api.valid_tokens.clear()

    api.on_request = ends_at_first_track
    result = await pull(integration)

    assert result["vehicles_skipped"] == 0 and result["observations_sent"] == 4
    assert refused_before_login and refused_before_login[0] >= 2  # several requests hit the dead token
    assert api.logins == 2  # yet one login for all of them


@pytest.mark.asyncio
async def test_c_a_token_ended_twice_in_a_run_is_renewed_twice(api, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    for object_id in (1, 2, 3, 4):
        api.add_vehicle(object_id)
        api.add_point(object_id, NOW_MS - MINUTE)
    api.tokens_end_at = {2, 4}

    result = await pull(integration)

    assert result["vehicles_skipped"] == 0 and result["observations_sent"] == 4
    assert api.logins == 3


@pytest.mark.asyncio
async def test_d_a_401_for_one_vehicle_while_a_later_request_succeeds_costs_no_login(api, state, sent, warnings,
                                                                                    integration, mocker):
    for object_id in (1, 2, 3, 4, 5):
        api.add_vehicle(object_id)
        api.add_point(object_id, NOW_MS - MINUTE)
    api.fail(2, 401)
    get_track = client.get_track

    async def answered_late(endpoint, token, object_id, *args, **kwargs):
        if object_id == 2:  # sent before vehicles 3 to 5, answered after them
            for _ in range(2000):
                if {3, 4, 5} <= {request[0] for request in api.history_requests}:
                    break
                await asyncio.sleep(0)
        return await get_track(endpoint, token, object_id, *args, **kwargs)

    mocker.patch.object(handlers.client, "get_track", answered_late)
    result = await pull(integration)

    assert result["vehicles_skipped"] == 1 and result["observations_sent"] == 4
    assert api.logins == 1
    assert "although the access token works" in last_error(state, integration, 2)


@pytest.mark.asyncio
async def test_d_a_401_with_nothing_to_prove_the_token_renews_once_then_fails_the_vehicle(api, state, sent,
                                                                                         warnings, integration,
                                                                                         mocker):
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(1, NOW_MS - MINUTE)
    api.fail(2, 401)

    result = await pull(integration)

    assert result["vehicles_skipped"] == 1 and result["observations_sent"] == 1
    assert api.logins == 2
    assert "even with a new access token" in last_error(state, integration, 2)
    # A failure for this run, reported as such: never as Gestfrota refusing access.
    assert any(t.startswith("Could not read 1 vehicle this run") for t in titles(warnings))
    assert not any("can't be pulled" in t for t in titles(warnings))


@pytest.mark.asyncio
async def test_e_many_vehicles_with_401_spend_at_most_the_wasted_logins(api, state, sent, warnings, integration,
                                                                       mocker):
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    for object_id in range(1, 7):
        api.add_vehicle(object_id)
        api.fail(object_id, 401)
    api.add_vehicle(7)
    api.add_point(7, NOW_MS - MINUTE)

    result = await pull(integration)

    assert result["vehicles_skipped"] == 6 and result["observations_sent"] == 1
    assert api.logins == 1 + handlers.WASTED_RENEWALS_PER_RUN
    assert "no new login was tried" in last_error(state, integration, 4)


@pytest.mark.asyncio
async def test_f_every_vehicle_with_401_fails_the_run_as_api_access(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.fail(1, 401)
    api.fail(2, 401)
    with pytest.raises(IntegrationAuthError, match="HTTP 401 for every vehicle this run reached .* accepts the login"):
        await pull(integration)


@pytest.mark.asyncio
async def test_g_a_login_refused_when_renewing_fails_the_run_as_credentials(api, state, sent, warnings,
                                                                           integration):
    api.add_vehicle(1)
    await pull(integration)  # keeps a token
    api.expire_tokens()
    api.refuse_login = True  # the password was changed
    api.now += 600
    with pytest.raises(IntegrationAuthError, match="Gestfrota refused the login"):
        await pull(integration)


@pytest.mark.asyncio
async def test_h_a_token_ended_after_the_wasted_logins_are_spent_recovers_next_run(api, state, sent, warnings,
                                                                                  integration, mocker):
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    for object_id in (1, 2, 3):
        api.add_vehicle(object_id)
        api.fail(object_id, 401)
    api.add_vehicle(4)
    api.add_point(4, NOW_MS - MINUTE)
    api.tokens_end_at = {4}

    # Every vehicle got 401, three of them with a token from a login just accepted: the account's API access.
    with pytest.raises(IntegrationAuthError, match="HTTP 401 for every vehicle this run reached"):
        await pull(integration)
    assert "no new login was tried" in last_error(state, integration, 4)
    assert "cursor" not in state.vehicle(integration, 4)  # nothing lost: read again next run

    api.now += 600
    await pull(integration)
    assert sent_times(sent, source="356000000000004") == [iso(NOW_MS - MINUTE)]


@pytest.mark.asyncio
async def test_i_v1_and_v2_ending_each_others_tokens_cost_one_login_a_run(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    api.add_point(1, NOW_MS - MINUTE)
    for run in range(3):
        api.expire_tokens()  # v1 logged in since the last run
        await pull(integration)
        api.now += 600
    assert api.logins == 3
    assert len(observations(sent)) == 1


@pytest.mark.asyncio
async def test_a_401_on_the_repeat_after_a_login_elsewhere_is_not_called_an_access_problem(api, state, sent,
                                                                                         warnings, integration):
    api.add_vehicle(1)
    api.add_vehicle(2)
    api.add_point(2, NOW_MS - MINUTE)
    api.fail(1, 401)

    result = await pull(integration)

    assert result["vehicles_skipped"] == 1
    assert state.vehicle(integration, 1)["failures"] == 1
    assert not any("can't be pulled" in t for t in titles(warnings))  # not in the daily "refused" report


@pytest.mark.asyncio
async def test_a_split_send_cancelled_by_the_runners_limit_keeps_what_gundi_took(api, state, sent, warnings,
                                                                                integration, mocker):
    one_batch(mocker)
    api.add_vehicle(1)
    stamps = [NOW_MS - m * MINUTE for m in (4, 3, 2, 1)]
    for stamp in stamps:
        api.add_point(1, stamp)
    calls = []

    async def gundi(observations, **kwargs):
        calls.append(len(observations))
        if len(calls) == 2:
            await asyncio.Event().wait()  # Gundi takes the first request, then hangs until the limit
        return {}

    sent.side_effect = gundi
    run = asyncio.ensure_future(pull(integration))
    for _ in range(2000):
        if len(calls) == 2:
            break
        await asyncio.sleep(0)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    assert state.vehicle(integration, 1)["cursor"] == stamps[1]


# Sixth review (2026-12-11)

@pytest.mark.asyncio
async def test_f_a_large_account_with_401_on_every_track_fails_as_api_access(api, state, sent, warnings,
                                                                            integration):
    # More vehicles than the wasted logins cover: the later ones' 401s are unconfirmed, but the run's verdict
    # still rests on those that came with a token from an accepted login.
    for object_id in range(1, 21):
        api.add_vehicle(object_id)
        api.fail(object_id, 401)
    with pytest.raises(IntegrationAuthError, match=r"HTTP 401 for every vehicle this run reached \(20 of 20\)"):
        await pull(integration)
    assert api.logins == 1 + handlers.WASTED_RENEWALS_PER_RUN


@pytest.mark.asyncio
async def test_a_retry_is_compared_by_the_attempt_that_got_the_401_not_the_first(state, mocker):
    session = handlers._Session("integration", handlers.Credentials(ENDPOINT, "fleet1", SecretStr("s3cret")))
    session._token = "old"
    mocker.patch.object(handlers.client, "login", AsyncMock(return_value="new"))
    attempts = []

    async def other_vehicle(endpoint, token, **kwargs):
        return "read"

    async def vehicle_a(endpoint, token, **kwargs):
        attempts.append(token)
        if len(attempts) == 1:
            # Gestfrota fails it; meanwhile another vehicle's request succeeds with the same token...
            assert await session.call(other_vehicle) == "read"
            raise handlers.GestfrotaRequestRejected(what="track", status_code=503)
        if token == "old":
            # ...and then the token stops working: the retry gets 401.
            raise handlers.GestfrotaTokenExpired(what="track", status_code=401)
        return "track"

    assert await session.call(vehicle_a) == "track"  # renewed, not taken as "the token works"
    assert attempts == ["old", "old", "new"]
    handlers.client.login.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_kept_token_with_spaces_around_it_is_sent_trimmed(api, state, sent, warnings, integration):
    api.add_vehicle(1)
    await pull(integration)
    for key in [k for k in state.values if k[1] == handlers.TOKEN_ACTION_ID]:
        state.values[key] = {"token": " tok-1\n", "issued_at": NOW}
    api.now += 600

    await pull(integration)

    assert api.logins == 1 and api.unauthorized == 0
