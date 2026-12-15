"""Client for the Gestfrota vehicle-tracking API.

Gestfrota publishes no API documentation we have. Everything here follows the Gundi v1
connector (cdip-integrations/gestfrota), which ran against the live API:

- Log in with `POST {api root}Token`, JSON `{"username", "password", "subuserid": 0,
  "language": "en-us"}`. The token is `accessToken` in the JSON answer, and every other
  request sends it as `Authorization: Bearer {token}`.
- `GET Objects` lists the account's vehicles; each record's `main` holds the vehicle's
  fields (`id`, `imei`, `name`, ...).
- `POST ObjectsHistory` with `{"from": <ms>, "till": <ms>, "objectID": <main.id>}` returns
  `{"track": {"intervals": [...]}}`, or an empty body when there is no track. An interval
  holds either `point`, one point string, or `points`, several of them run together.
- A point string is space-separated: `"<epoch ms> <lat> <lon> <altitude> <speed> <direction>
  <satellites>"`.

This module is independent of Gundi: functions take plain values, return plain values, and
raise the exceptions below. Retries, re-login and time budgets are the caller's concern.
"""
import json
import math
from datetime import datetime, timezone
from typing import Any, Dict, List, NamedTuple, Optional

import httpx

DEFAULT_TIMEOUT = httpx.Timeout(20.0, connect=3.1)  # as in the v1 connector

# The values of a point string after its timestamp, named as v1 named them in `additional`.
POINT_FIELDS = ("latitude", "longitude", "altitude", "speed", "direction", "satCount")
POINT_SIZE = 1 + len(POINT_FIELDS)
# A point needs its timestamp, latitude and longitude; v1 sent points without the other values.
MIN_POINT_SIZE = 3
# A point's timestamp must be after this (2000-01-01, epoch ms), so a small number such as a satellite
# count is never read as a 1970 timestamp. It also marks where each point of a `points` run starts: no
# other value of a point (a position, altitude, speed, direction or satellite count) is that large.
EARLIEST_TIMESTAMP_MS = 946_684_800_000
# How much of an unreadable track item is kept as a sample for the activity log.
SAMPLE_LENGTH = 200


# Errors

class GestfrotaError(Exception):
    """Base class for Gestfrota client errors."""


class GestfrotaConnectionError(GestfrotaError):
    """Gestfrota could not be reached, or the connection broke before a full answer arrived."""

    def __init__(self, *, what: str, error: Exception):
        self.what = what
        self.error = error
        super().__init__(f"Could not reach Gestfrota for the {what} request: {type(error).__name__}")


class GestfrotaBadResponse(GestfrotaError):
    """Gestfrota answered with a success status but a body that can't be read."""

    def __init__(self, *, what: str, reason: str):
        self.what = what
        self.reason = reason
        super().__init__(f"Gestfrota returned an unreadable {what} response: {reason}")


class GestfrotaRequestRejected(GestfrotaError):
    """Gestfrota answered with an error status."""

    def __init__(self, *, what: str, status_code: int, message: str = ""):
        self.what = what
        self.status_code = status_code
        super().__init__(message or f"Gestfrota rejected the {what} request: HTTP {status_code}")


class GestfrotaAuthError(GestfrotaRequestRejected):
    """The login was refused: the username or password is wrong, or the account may not use the API."""

    def __init__(self, *, status_code: int, reason: str = ""):
        detail = f" ({reason})" if reason else ""
        super().__init__(
            what="login", status_code=status_code,
            message=f"Gestfrota refused the login: HTTP {status_code}{detail}. "
                    "Check the Gestfrota username and password.")


class GestfrotaTokenExpired(GestfrotaRequestRejected):
    """A data request was refused with HTTP 401: the token is no longer valid. Log in again."""


class GestfrotaForbidden(GestfrotaRequestRejected):
    """A data request was refused with HTTP 403: the account may not read this resource."""


class GestfrotaNotFound(GestfrotaRequestRejected):
    """A data request was answered with HTTP 404: e.g. a vehicle Gestfrota no longer knows."""


class GestfrotaRateLimited(GestfrotaRequestRejected):
    """Gestfrota refused a request with HTTP 429."""


_REJECTIONS = {401: GestfrotaTokenExpired, 403: GestfrotaForbidden, 404: GestfrotaNotFound,
               429: GestfrotaRateLimited}
# Statuses a login is refused with when the credentials are wrong. v1 took any failed login as
# "unauthorized"; Gestfrota's answer to wrong credentials is undocumented.
_LOGIN_REFUSED = (400, 401, 403)


# Values

class Vehicle(NamedTuple):
    # Gestfrota's id for the vehicle, as text: unique, and the key of its saved state.
    id: str
    # The id as Gestfrota sent it, for the history request.
    object_id: Any
    # The device id of its observations, or None when the vehicle has none.
    imei: Optional[str]
    name: Optional[str]
    # The vehicle's `main` record, as Gestfrota sent it.
    main: Dict[str, Any]


class VehicleList(list):
    """The vehicles of an account, and how many records could not be used."""

    def __init__(self, vehicles=(), *, unreadable: int = 0):
        super().__init__(vehicles)
        # Records without a `main` or an id, which can't be fetched.
        self.unreadable = unreadable


class Point(NamedTuple):
    recorded_at: datetime
    timestamp_ms: int
    latitude: float
    longitude: float
    # POINT_FIELDS with the point's values as Gestfrota wrote them (text), as v1 sent them.
    details: Dict[str, str]


class Track(NamedTuple):
    points: List[Point]
    # Intervals or point strings that could not be read, and a sample of the last of them.
    unreadable: int = 0
    sample: Optional[str] = None


# Pure helpers

def _text(value: Any) -> Optional[str]:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text or None


def vehicle_from_record(record: Any) -> Optional[Vehicle]:
    """An `Objects` record as a Vehicle, or None if it has no `main` with an id."""
    main = record.get("main") if isinstance(record, dict) else None
    if not isinstance(main, dict):
        return None
    object_id = main.get("id")
    if _text(object_id) is None:
        return None
    return Vehicle(id=_text(object_id), object_id=object_id, imei=_text(main.get("imei")),
                   name=_text(main.get("name")), main=main)


def parse_point(values: List[str]) -> Optional[Point]:
    """A point from its values (timestamp first), or None if it can't be read."""
    if len(values) < MIN_POINT_SIZE:
        return None
    try:
        timestamp_ms = int(values[0])
        latitude, longitude = float(values[1]), float(values[2])
        recorded_at = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None
    if not (math.isfinite(latitude) and math.isfinite(longitude)) or timestamp_ms < EARLIEST_TIMESTAMP_MS:
        return None
    return Point(recorded_at=recorded_at, timestamp_ms=timestamp_ms, latitude=latitude, longitude=longitude,
                 details=dict(zip(POINT_FIELDS, values[1:POINT_SIZE])))


def _is_timestamp(value: str) -> bool:
    try:
        return int(value) >= EARLIEST_TIMESTAMP_MS
    except ValueError:
        return False


def _point_groups(values: List[str]) -> List[List[str]]:
    """A `points` run's values, cut into one list per point.

    v1 cut every POINT_SIZE values, so one point short of a value shifted every point after it. Here a point
    starts at each timestamp and runs to the next one (POINT_SIZE values at most), so a short point costs
    only itself. Values before the first timestamp, or past a point's POINT_SIZE, make a group of their own,
    which won't read as a point and is counted unreadable.
    """
    groups: List[List[str]] = []
    for value in values:
        current = groups[-1] if groups else None
        point_is_full = current is not None and _is_timestamp(current[0]) and len(current) >= POINT_SIZE
        if current is None or _is_timestamp(value) or point_is_full:
            groups.append([value])
        else:
            current.append(value)
    return groups


def _sample(item: Any) -> str:
    text = item if isinstance(item, str) else json.dumps(item, default=str)
    return text[:SAMPLE_LENGTH]


def parse_intervals(intervals: List[Any]) -> Track:
    """The points of a track's intervals, counting what can't be read rather than failing on it.

    As v1: an interval's `point` is used when it can be read, and its `points` otherwise. Unlike v1,
    which ended the run on any of these, an unreadable interval or point is counted and skipped, and
    repeated spaces between values are ignored in `point` as they were in `points`.
    """
    points: List[Point] = []
    unreadable, sample = 0, None
    for interval in intervals:
        if not isinstance(interval, dict):
            unreadable, sample = unreadable + 1, _sample(interval)
            continue
        point, run = interval.get("point"), interval.get("points")
        if isinstance(point, str) and point.strip():
            parsed = parse_point(point.split())
            if parsed:
                points.append(parsed)
                continue
            if not isinstance(run, str):
                unreadable, sample = unreadable + 1, _sample(point)
                continue
        if isinstance(run, str):
            for group in _point_groups(run.split()):
                parsed = parse_point(group)
                if parsed:
                    points.append(parsed)
                else:
                    unreadable, sample = unreadable + 1, _sample(" ".join(group))
            continue
        unreadable, sample = unreadable + 1, _sample(interval)
    return Track(points=points, unreadable=unreadable, sample=sample)


# Requests

def _url(endpoint: str, path: str) -> str:
    # v1 appended the path to the stored endpoint as is, so endpoints were stored ending in "/".
    return f"{endpoint.rstrip('/')}/{path}"


async def _send(method: str, url: str, *, what: str, timeout: httpx.Timeout,
                http: Optional[httpx.AsyncClient] = None, **kwargs) -> httpx.Response:
    """One request, on `http` when given so a run's requests share its connections, else on a client of its own."""
    try:
        if http is not None:
            return await http.request(method, url, timeout=timeout, **kwargs)
        async with httpx.AsyncClient(timeout=timeout) as client:
            return await client.request(method, url, **kwargs)
    except (httpx.TransportError, httpx.DecodingError, httpx.InvalidURL) as e:
        # InvalidURL: an API root httpx can't send to, so Gestfrota can't be reached at it.
        raise GestfrotaConnectionError(what=what, error=e) from e


def _json(response: httpx.Response, what: str) -> Any:
    if not response.content.strip():
        return None
    try:
        return response.json()
    except ValueError as e:
        raise GestfrotaBadResponse(what=what, reason="not JSON") from e


def _check(response: httpx.Response, what: str):
    if not 200 <= response.status_code < 300:
        rejection = _REJECTIONS.get(response.status_code, GestfrotaRequestRejected)
        raise rejection(what=what, status_code=response.status_code)


def _bearer(token: str) -> Dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def login(endpoint: str, username: str, password: str, *,
                timeout: httpx.Timeout = DEFAULT_TIMEOUT, http: Optional[httpx.AsyncClient] = None) -> str:
    """Log in and return the access token."""
    response = await _send(
        "POST", _url(endpoint, "Token"), what="login", timeout=timeout, http=http,
        # "language" must be "en-us": "string" stopped the v1 integration working (GUNDI-2840).
        json={"username": username, "password": password, "subuserid": 0, "language": "en-us"})
    if response.status_code in _LOGIN_REFUSED:
        raise GestfrotaAuthError(status_code=response.status_code)
    if response.status_code == 429:
        raise GestfrotaRateLimited(what="login", status_code=429)
    if not 200 <= response.status_code < 300:
        raise GestfrotaRequestRejected(what="login", status_code=response.status_code)
    body = _json(response, "login")
    token = body.get("accessToken") if isinstance(body, dict) else None
    if not isinstance(token, str) or not token.strip():
        # Not a refusal: the login succeeded, but the answer isn't Gestfrota's (a wrong API URL, say), so it
        # isn't reported as wrong credentials.
        raise GestfrotaBadResponse(what="login", reason="no access token in the response")
    return token.strip()


async def get_vehicles(endpoint: str, token: str, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                       http: Optional[httpx.AsyncClient] = None) -> VehicleList:
    """The account's vehicles."""
    what = "vehicle list"
    response = await _send("GET", _url(endpoint, "Objects"), what=what, timeout=timeout, http=http,
                           headers=_bearer(token))
    _check(response, what)
    body = _json(response, what)
    if body is None:
        return VehicleList()
    if not isinstance(body, list):
        raise GestfrotaBadResponse(what=what, reason="expected a JSON list")
    vehicles = [vehicle for vehicle in map(vehicle_from_record, body) if vehicle]
    return VehicleList(vehicles, unreadable=len(body) - len(vehicles))


async def get_track(endpoint: str, token: str, object_id: Any, from_ms: int, till_ms: int, *,
                    timeout: httpx.Timeout = DEFAULT_TIMEOUT, http: Optional[httpx.AsyncClient] = None) -> Track:
    """A vehicle's points between two times (epoch milliseconds), in the order Gestfrota sent them."""
    what = "track"
    response = await _send("POST", _url(endpoint, "ObjectsHistory"), what=what, timeout=timeout, http=http,
                           headers=_bearer(token), json={"from": from_ms, "till": till_ms, "objectID": object_id})
    _check(response, what)
    body = _json(response, what)
    if body is None:
        return Track(points=[])  # Gestfrota answers with an empty body when there is no track (as v1 handled)
    if not isinstance(body, dict):
        raise GestfrotaBadResponse(what=what, reason="expected a JSON object")
    track = body.get("track")
    if track is None:
        return Track(points=[])
    intervals = track.get("intervals") if isinstance(track, dict) else None
    if intervals is None and isinstance(track, dict):
        return Track(points=[])
    if not isinstance(intervals, list):
        raise GestfrotaBadResponse(what=what, reason="expected track.intervals to be a list")
    return parse_intervals(intervals)
