"""Gestfrota actions: check the credentials, and pull every vehicle's track into Gundi.

Built to cdip-integrations/gestfrota/plan.md and gestfrota_v2_migration.feature (CONNECTORS-845).
"""
import asyncio
import functools
import hashlib
import itertools
import logging
import time
from collections import deque
from typing import Dict, List, NamedTuple, Optional, Tuple
from urllib.parse import urlparse

import httpx
import pydantic
import stamina
from gundi_core.events import LogLevel
from gundi_core.schemas.v2 import Integration

from app import settings
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger, ephemeral_run, log_action_activity
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
    source_status_code,
)
from app.services.gundi import GUNDI_API_RETRY, send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.utils import find_config_for_action
from . import client
from .client import (
    GestfrotaAuthError,
    GestfrotaBadResponse,
    GestfrotaConnectionError,
    GestfrotaError,
    GestfrotaForbidden,
    GestfrotaNotFound,
    GestfrotaRateLimited,
    GestfrotaRequestRejected,
    GestfrotaTokenExpired,
    Point,
    Vehicle,
)
from .configurations import AuthenticateConfig, PullObservationsConfig
from .core import action_title

logger = logging.getLogger(__name__)

state_manager = IntegrationStateManager()

PULL_OBSERVATIONS_ACTION_ID = "pull_observations"
# State kept under the pull action, each under its own source_id:
#   "vehicle:<Gestfrota id>"  {"cursor": <epoch ms of the newest point sent>} and, while the vehicle fails,
#                             "failures": <runs in a row>, "failing_since": <epoch s>, "last_error": <text>
#   RUN_LOCK_SOURCE_ID        held while a pull runs, so a slow run is never overlapped by the next one
#   RESUME_SOURCE_ID          {"vehicle": <Gestfrota id>}: the first vehicle a run didn't finish
#   "__reported__:<problem>:<Gestfrota id>"  set for REPORT_EVERY_SECONDS once a vehicle is reported
#   UNREADABLE_REPORT_SOURCE_ID  {"at": <epoch s>, "count": n}: the last report of unreadable track data
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
RESUME_SOURCE_ID = "__pull_observations_resume__"
REPORTED_SOURCE_ID = "__reported__"
UNREADABLE_REPORT_SOURCE_ID = "__unreadable_data_report__"
# Gestfrota access tokens, kept between runs as v1 did (v1 kept them 24 hours in Redis).
TOKEN_ACTION_ID = "gestfrota_session"
# A kept token older than this is not used. The template's state manager can't give it a TTL, so the
# entry itself stays in Redis until the next login for the same credentials overwrites it.
TOKEN_MAX_AGE_SECONDS = 24 * 3600
# New logins a run may make that didn't help: the request repeated with the new token got HTTP 401 too, and no
# request proved the new token works. Logins that replace a token that really stopped working don't count.
WASTED_RENEWALS_PER_RUN = 3

# Retries within a run, for failures that may pass: Gestfrota unreachable, throttling, server errors.
RETRY_ATTEMPTS = 3
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = RETRY_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30

VEHICLE_CONCURRENCY = 4
OBSERVATIONS_BATCH_SIZE = 200
MS_PER_DAY = 24 * 3600 * 1000

# The activity log (the portal's Logs tab) gets at most three warnings a run, whatever the number of
# vehicles or points (plan.md, "Logging"): one for the vehicles that failed this run, one for those that
# can't be pulled, and one for track data that couldn't be read.
# A vehicle failing on an error that may pass is listed in its run's warning for this many runs in a
# row; after that it is reported as one that can't be pulled, at most once every REPORT_EVERY_SECONDS.
FAILED_RUNS_BEFORE_DAILY_REPORT = 3
REPORT_EVERY_SECONDS = 24 * 3600
# Unreadable track data is reported once every REPORT_EVERY_SECONDS, or sooner when a run finds this
# many times as much as the last report did.
UNREADABLE_REPORT_JUMP = 10
# The end-of-run report gets this long in all (kept in hand by STOP_SENDING_BEFORE_LIMIT_SECONDS), and
# Redis this long for each check of what was reported.
REPORT_TIMEOUT_SECONDS = 20
REPORT_STATE_TIMEOUT_SECONDS = 5

# No batch is sent to Gundi later than this before the runner's limit (MAX_ACTION_EXECUTION_TIME): room
# for the Gundi retry loop (its timeout plus its longest wait; see app/services/gundi.py), the end-of-run
# report, and the cursor and resume-point saves.
# The runner's clock starts before the handler does: the activity logger first publishes the run's start,
# which may take up to its 20 s timeout. The run's deadlines are measured from the handler's start, so
# that much more is kept in hand.
ACTION_START_ALLOWANCE_SECONDS = 20
STOP_SENDING_BEFORE_LIMIT_SECONDS = (int(GUNDI_API_RETRY["timeout"] + GUNDI_API_RETRY["wait_max"])
                                     + REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30)
# No Gestfrota call is started later than this before the runner's limit. A call in flight then ends
# within one retry budget, so well before the limit.
STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS = STOP_SENDING_BEFORE_LIMIT_SECONDS + 30
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's lock
# never expires and a run never releases a lock a later run has taken.
RUN_LOCK_TTL_MARGIN_SECONDS = 60
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all.
RUN_LOCK_RELEASE_SECONDS = 45

# Connection failures that mean Gestfrota itself can't be reached, as opposed to one slow response.
UNREACHABLE = (httpx.ConnectError, httpx.ConnectTimeout)

# Gundi statuses that reject the observations sent rather than the integration. A rejected request is
# split in halves and sent again, so only the observations Gundi refuses are rejected. Then, for one batch:
#   - some of it accepted, and the rest refused one by one: those are bad data, skipped and counted.
#   - all of it refused, or a rejected request that can't be split further this run (the split budget is
#     spent): that may be Gundi's fault rather than the data's, and the good can't be told from the bad.
#     The batch is held: the vehicle fails for the run and its cursor stays before the batch, so it is
#     sent again next run. A batch held for SKIP_HELD_BATCH_AFTER_SECONDS is skipped, so one bad point
#     (a vehicle's newest, say, alone in its batch) can't stop the vehicle for good. Only the points that
#     were held are skipped (up to `held_through`, the held batch's last time): points that arrived since
#     and are sent with them get their own chance, and their own hold if refused. A point uploaded late
#     with a time inside the held range is skipped with it: a time is all the cursor can tell apart.
# Any other Gundi failure is the same for every vehicle, so it ends the run.
GUNDI_REJECTED_DATA_STATUSES = frozenset({400, 413, 422})
GUNDI_SPLIT_REQUESTS_PER_RUN = 50
SKIP_HELD_BATCH_AFTER_SECONDS = 24 * 3600

# Why a point is not sent, as counted in the run's result. A point dated after the end of the window read
# (a tracker's clock running fast) waits: it is sent by the first run whose window reaches its time. Sent
# now, it would stay after the cursor, which never passes the window's end, and be sent again every run.
ZERO_POSITION, OUT_OF_RANGE, AT_OR_BEFORE_CURSOR, DUPLICATE, IN_THE_FUTURE = (
    "zero_position", "out_of_range", "at_or_before_cursor", "duplicate", "in_the_future")
# How far past now a saved cursor may be and still be used (capped at now): only a cursor further out is
# damaged. A cursor is never saved past the window's end, but runners' clocks may differ a little.
CURSOR_CLOCK_TOLERANCE_MS = 3600 * 1000
# Why a vehicle can't be pulled, in the daily report.
NO_IMEI, REFUSED, NOT_FOUND, KEEPS_FAILING = "no_imei", "refused", "not_found", "keeps_failing"
# Where a vehicle's failure came from, to name the cause when every vehicle a run reached failed.
FROM_GESTFROTA, REFUSED_BY_GESTFROTA, REJECTED_BY_GUNDI = "gestfrota", "refused", "gundi"
# A 404: a vehicle Gestfrota no longer knows (e.g. deleted after the vehicle list was read). Not a refusal: it says
# nothing about the account's access.
NOT_FOUND_BY_GESTFROTA = "not_found"
# A 401 the token doesn't explain (see _Session.call): a failure for this run, never a refusal, as Gestfrota's
# meaning of it is undocumented (cdip-integrations/gestfrota/design-token-and-401.md).
UNAUTHORIZED = "unauthorized"
# A 401 no new login was tried for (the wasted renewals spent): the token may simply have stopped working.
UNAUTHORIZED_UNCONFIRMED = "unauthorized_unconfirmed"


def _clock() -> float:
    return time.monotonic()


def _now() -> float:
    return time.time()


@functools.lru_cache(maxsize=None)
def _warn_short_limit(limit: float, kept: float):
    """Logged once per process for each limit, not on every run: the limit only changes per deployment."""
    logger.warning("MAX_ACTION_EXECUTION_TIME (%s s) is short for a pull, which keeps %s s in hand for slow "
                   "calls; keeping %.0f s instead.", limit, STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS, kept)


def _deadlines(started_at: float) -> Tuple[float, float]:
    """When a run stops starting Gestfrota calls, and when it stops sending to Gundi.

    When MAX_ACTION_EXECUTION_TIME is under twice the time a run keeps in hand, both margins shrink to
    fit in half of it, so the run still pulls vehicles.
    """
    limit = settings.MAX_ACTION_EXECUTION_TIME
    scale = min(1.0, limit / 2 / STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS)
    if scale < 1:
        _warn_short_limit(limit, STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS * scale)
    return (started_at + limit - STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - STOP_SENDING_BEFORE_LIMIT_SECONDS * scale)


class Credentials(NamedTuple):
    endpoint: str
    username: str
    password: pydantic.SecretStr  # unwrapped only for the login call, so a repr or traceback shows it masked


def _endpoint(auth_config: AuthenticateConfig) -> str:
    """The Gestfrota API root: the Connection URL in the Authentication settings (a default when left blank).

    Not the connection's base URL: the portal shows no field for it for this type.
    """
    endpoint = auth_config.endpoint
    check = "check the Connection URL in the connection's Authentication settings."
    parsed = urlparse(endpoint)
    # The login sends the password as typed, and every request the token, so plain http is refused.
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise IntegrationConfigurationError(
            f"The Gestfrota API URL must be a full URL starting with https://: {check}")
    if parsed.query or parsed.fragment:
        # Endpoint paths are appended to it, so they would land after the query string.
        raise IntegrationConfigurationError(
            f"The Gestfrota API URL must be the API root, without a ?query or #fragment: {check}")
    try:
        port_ok = parsed.port is None or parsed.port > 0  # parsed.port raises on a port that isn't a number
        httpx.URL(endpoint)
    except (ValueError, httpx.InvalidURL):
        port_ok = False
    if not port_ok or not parsed.hostname or any(char.isspace() for char in parsed.hostname):
        # Otherwise httpx refuses it at the first request, as an error no connection test would explain.
        raise IntegrationConfigurationError(
            f"The Gestfrota API URL has an invalid host or port: {check}")
    if parsed.username or parsed.password:
        # It would be shown wherever the URL is (the portal, logs); the credentials go in Authentication.
        raise IntegrationConfigurationError(
            "The Gestfrota API URL must not contain a username or password: set those in the Username and "
            "Password fields of the connection's Authentication settings.")
    return endpoint


def _get_credentials(integration: Integration, auth_config: Optional[AuthenticateConfig] = None) -> Credentials:
    """The API root, username and password for an integration, from its Authentication settings."""
    if auth_config is None:
        stored = find_config_for_action(configurations=integration.configurations, action_id="auth")
        if not stored:
            raise IntegrationConfigurationError(
                "The connection has no Gestfrota credentials: set the username and password in its "
                "Authentication settings.")
        try:
            auth_config = AuthenticateConfig.parse_obj(stored.data)
        except pydantic.ValidationError as e:
            # Name the fields only: the error text can echo the values, the password included.
            fields = sorted({".".join(str(part) for part in error["loc"]) for error in e.errors()})
            raise IntegrationConfigurationError(
                f"The connection's Authentication settings are invalid ({', '.join(fields)}): "
                "correct them in its Authentication settings.") from None
    return Credentials(endpoint=_endpoint(auth_config), username=auth_config.username,
                       password=auth_config.password)


def _as_integration_error(error: GestfrotaError) -> IntegrationError:
    """The template's error type for a Gestfrota client error, so the portal shows the right category."""
    status_code = getattr(error, "status_code", None)
    if _is_bad_url(error):
        return IntegrationConfigurationError(
            "The Gestfrota API URL can't be used: check the Connection URL in the connection's Authentication "
            "settings.")
    if isinstance(error, GestfrotaAuthError):
        return IntegrationAuthError(str(error), status_code=status_code)
    if isinstance(error, GestfrotaRateLimited):
        return IntegrationRateLimitError(str(error), status_code=status_code)
    if isinstance(error, GestfrotaConnectionError):
        return IntegrationConnectionError(str(error))
    if isinstance(error, (GestfrotaBadResponse, GestfrotaRequestRejected)):
        return IntegrationBadResponseError(str(error), status_code=status_code)
    return IntegrationError(str(error))


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    """Check the Gestfrota credentials by logging in, for the portal's connection test."""
    try:
        credentials = _get_credentials(integration, auth_config=action_config)
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "error": e.message}
    try:
        await client.login(credentials.endpoint, credentials.username, credentials.password.get_secret_value())
    except GestfrotaAuthError as e:
        return {"valid_credentials": False, "error": str(e)}
    except GestfrotaError as e:
        if _is_bad_url(e):
            return {"valid_credentials": False, "error": _as_integration_error(e).message}
        # Gestfrota could not say either way (unreachable, rate limited, a server error): report the
        # failure rather than call the credentials invalid.
        raise _as_integration_error(e) from e
    return {"valid_credentials": True}


# Pull observations

def _is_bad_url(error: Exception) -> bool:
    return isinstance(error, GestfrotaConnectionError) and isinstance(error.error, httpx.InvalidURL)


def _is_retryable(error: Exception) -> bool:
    if _is_bad_url(error):
        return False  # it would fail the same way every time
    if isinstance(error, (GestfrotaConnectionError, GestfrotaRateLimited)):
        return True
    return type(error) is GestfrotaRequestRejected and error.status_code >= 500


def _is_systemic(error: GestfrotaError) -> bool:
    """Whether a failure affects every vehicle, so the run stops rather than skipping one vehicle."""
    if isinstance(error, (GestfrotaAuthError, GestfrotaRateLimited)):
        return True
    return isinstance(error, GestfrotaConnectionError) and isinstance(error.error, UNREACHABLE)


async def _with_retries(func, *args, **kwargs):
    async for attempt in stamina.retry_context(on=_is_retryable, attempts=RETRY_ATTEMPTS,
                                               timeout=RETRY_BUDGET_SECONDS, **RETRY_WAIT):
        with attempt:
            return await func(*args, **kwargs)


class _OutOfTime(Exception):
    """A Gestfrota call was given up on because the run's time for Gestfrota calls is up."""


class _SendTimeUp(Exception):
    """Send-by came before a request to Gundi: the rest is sent next run."""


class _BatchRejected(Exception):
    """Gundi rejected a whole batch of a vehicle's observations."""

    def __init__(self, error: Exception):
        self.error = error
        self.status_code = source_status_code(error)
        # Set by _send_batch, so a batch whose worker was cancelled can still be recorded (see run()).
        self.vehicle: Optional[Vehicle] = None
        self.state: Optional[dict] = None
        super().__init__(f"Gundi rejected the vehicle's observations: {error}")


class _Unauthorized(GestfrotaError):
    """HTTP 401 for one request that the token doesn't explain (see _Session.call): that request fails."""

    def __init__(self, what: str, reason: str, login_works: bool = True):
        self.what = what
        self.status_code = 401
        # False when no new login was tried for it: then the token may simply have stopped working.
        self.login_works = login_works
        super().__init__(f"Gestfrota answered HTTP 401 to the {what} request {reason}")


class _Session:
    """Gestfrota calls with an access token: kept between runs, renewed when it stops working.

    A single 401 can't say whether the token has stopped working or Gestfrota refuses that one request, and
    Gestfrota doesn't document which it means. So a 401 is judged by what the run's other requests show:
    every request takes the next number of a sequence when sent, and each token's highest-numbered request
    that succeeded is kept. See call() and cdip-integrations/gestfrota/design-token-and-401.md.
    """

    def __init__(self, integration_id: str, credentials: Credentials, http: Optional[httpx.AsyncClient] = None):
        self.integration_id = integration_id
        self.credentials = credentials
        # One client for the run, so calls reuse its connections rather than opening one each.
        self.http = http
        # The cache key changes with the account or API root, so a token is never used for another account.
        # The password stays out of it: the key is a Redis key name, readable to anyone who can list keys. A
        # token kept from before a password change is refused by Gestfrota, and the session logs in again.
        identity = "|".join([credentials.endpoint, credentials.username])
        self.cache_key = hashlib.sha256(identity.encode()).hexdigest()[:32]
        self._token: Optional[str] = None
        self._generation = 0  # one up with each login this run: compared, not tokens, which might repeat
        self._sequence = itertools.count(1)
        self._proven: Dict[int, int] = {}  # generation -> the highest request number that succeeded with it
        self._wasted_renewals = 0
        self._login_lock = asyncio.Lock()
        # Past this, a refused token is not renewed and the call not repeated (_OutOfTime instead).
        self.deadline: Optional[float] = None

    def _time_is_up(self) -> bool:
        return self.deadline is not None and _clock() >= self.deadline

    async def _get_token(self) -> Tuple[str, int]:
        if not self._token:
            async with self._login_lock:
                if not self._token:
                    cached = await _saved_state(self.integration_id, TOKEN_ACTION_ID, self.cache_key)
                    issued_at = cached.get("issued_at")
                    fresh = _is_time(issued_at) and 0 <= _now() - issued_at < TOKEN_MAX_AGE_SECONDS
                    token = cached.get("token")
                    token = token.strip() if isinstance(token, str) else None  # sent in a header as it is
                    self._token = (token if fresh else None) or await self._login()
        return self._token, self._generation

    async def _login(self) -> str:
        token = await _with_retries(client.login, self.credentials.endpoint, self.credentials.username,
                                    self.credentials.password.get_secret_value(), http=self.http)
        try:
            await state_manager.set_state(self.integration_id, TOKEN_ACTION_ID,
                                          {"token": token, "issued_at": _now()}, source_id=self.cache_key)
        except Exception:
            # Only a cache: this run has its token, and the next run logs in again.
            logger.exception("Could not keep the Gestfrota access token for later runs (integration %s)",
                             self.integration_id)
        return token

    async def _renew(self, refused: int) -> Tuple[Optional[str], int, bool]:
        """A token to use in place of generation `refused`: (token, its generation, whether this call logged in
        for it). The current one if another call has renewed it since; else a new login's, unless the wasted
        renewals are spent: then (None, refused, False). One login however many calls ask at once."""
        async with self._login_lock:
            if self._generation != refused:
                return self._token, self._generation, False
            if self._wasted_renewals >= WASTED_RENEWALS_PER_RUN:
                return None, refused, False
            self._token = await self._login()
            self._generation += 1
            return self._token, self._generation, True

    async def _send(self, func, token: str, generation: int, args, kwargs):
        """One request, with its retries. Each attempt is numbered when sent: a retry may go out long after the
        first attempt, and the attempt that got the answer is the one to compare. A success is proof its token
        worked then."""
        numbers = []

        async def attempt(*attempt_args, **attempt_kwargs):
            numbers.append(next(self._sequence))
            return await func(*attempt_args, **attempt_kwargs)

        try:
            result = await _with_retries(attempt, self.credentials.endpoint, token, *args, **kwargs)
        except GestfrotaTokenExpired as e:
            e.number = numbers[-1]
            raise
        self._proven[generation] = max(self._proven.get(generation, 0), numbers[-1])
        return result

    def _works_since(self, generation: int, number: int) -> bool:
        """Whether a request sent after request `number`, with the same token, succeeded."""
        return self._proven.get(generation, 0) > number

    async def call(self, func, *args, **kwargs):
        """Call `func` with the token. On HTTP 401:

        1. Another call has renewed the token since: repeat with the new one, once. No login.
        2. A request sent after this one, with the same token, succeeded: the token works, so it's this request
           Gestfrota refuses. It fails (_Unauthorized), with no login.
        3. Otherwise the token is in doubt: log in again (one login for every call asking at once) and repeat,
           once. Not when WASTED_RENEWALS_PER_RUN is spent: then this request fails.
        4. A 401 on the repeat: this request fails. A login it made that didn't help counts as wasted.

        A 401 is never more than this request failing: it doesn't end the run, and isn't reported as Gestfrota
        refusing access, as nothing Gestfrota says supports that.
        """
        kwargs.setdefault("http", self.http)
        token, generation = await self._get_token()
        try:
            return await self._send(func, token, generation, args, kwargs)
        except GestfrotaTokenExpired as e:
            refused = e
        if self._time_is_up():
            raise _OutOfTime() from None
        if self._generation == generation and self._works_since(generation, refused.number):
            raise _Unauthorized(refused.what, "although the access token works") from refused
        token, generation, logged_in = await self._renew(generation)
        if token is None:
            raise _Unauthorized(refused.what, f"and no new login was tried: {WASTED_RENEWALS_PER_RUN} this run "
                                              "didn't help", login_works=False) from refused
        if self._time_is_up():
            raise _OutOfTime()
        try:
            return await self._send(func, token, generation, args, kwargs)
        except GestfrotaTokenExpired as e:
            if self._works_since(generation, e.number):
                raise _Unauthorized(e.what, "although the access token works") from e
            if logged_in:
                self._wasted_renewals += 1
            raise _Unauthorized(e.what, "even with a new access token") from e


# Fields of a vehicle's record that v1 left out of its observations.
DROPPED_VEHICLE_FIELDS = ("comment", "flags", "iconId", "id", "inventoryNumber")


def _drop_reason(point: Point) -> Optional[str]:
    if point.latitude == 0 and point.longitude == 0:
        return ZERO_POSITION
    if not (-90.0 <= point.latitude <= 90.0 and -180.0 <= point.longitude <= 180.0):
        return OUT_OF_RANGE
    return None


def _observation(vehicle: Vehicle, point: Point, subject_type: str) -> dict:
    """A point as a Gundi observation, laid out as v1 sent it, with the subject type v1 got from its settings."""
    vehicle_fields = {key: value for key, value in vehicle.main.items() if key not in DROPPED_VEHICLE_FIELDS}
    return {
        "source": vehicle.imei,
        "source_name": vehicle.name or vehicle.imei,
        # v1's connector sent none, but Gundi v1 filled one in from its device-group settings before routing; v2
        # doesn't, so the connection's setting is sent. EarthRanger applies it to new subjects only.
        "subject_type": subject_type,
        "type": "tracking-device",
        "recorded_at": point.recorded_at.isoformat(),
        "location": {"lat": point.latitude, "lon": point.longitude},
        # The point's values stay text, as v1 sent them (plan.md section 0).
        "additional": {**vehicle_fields, **point.details},
    }


def _batches(points: List[Point]):
    """Points, oldest first, in batches of about OBSERVATIONS_BATCH_SIZE, cut only where the time changes.

    The cursor is a time, and points at or before it are not sent again, so a batch never ends partway
    through the points that share a time.
    """
    batch: List[Point] = []
    for point in points:
        if len(batch) >= OBSERVATIONS_BATCH_SIZE and point.timestamp_ms != batch[-1].timestamp_ms:
            yield batch
            batch = []
        batch.append(point)
    if batch:
        yield batch


def _vehicle_state_id(vehicle: Vehicle) -> str:
    return f"vehicle:{vehicle.id}"


def _reported_source_id(problem: str, vehicle: Vehicle) -> str:
    return f"{REPORTED_SOURCE_ID}:{problem}:{vehicle.id}"


async def _saved_state(integration_id: str, action_id: str, source_id: str) -> dict:
    """A saved state; {} if what's saved isn't an object: older or damaged state may hold anything."""
    value = await state_manager.get_state(integration_id, action_id, source_id=source_id)
    return value if isinstance(value, dict) else {}


def _cursor(state: dict, till_ms: int) -> Optional[int]:
    """The vehicle's cursor, at most `till_ms`; None if it's unusable: not a time, or so far past now that it's
    damaged (see CURSOR_CLOCK_TOLERANCE_MS), as trusting it would read nothing until that time came."""
    cursor = state.get("cursor")
    if not isinstance(cursor, int) or isinstance(cursor, bool) or cursor > till_ms + CURSOR_CLOCK_TOLERANCE_MS:
        return None
    return min(cursor, till_ms)


def _is_time(value) -> bool:
    """Whether a saved value is an epoch time (a number, not a bool): older or damaged state may hold anything."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}{'s' * (count != 1)}"


class _Progress:
    """How far through a batch's observations Gundi has answered: accepted, or rejected one by one."""

    def __init__(self):
        self.answered = 0
        self.accepted = 0
        self.rejected_at: List[int] = []  # positions, in the batch, of observations rejected one by one


class _Problem(NamedTuple):
    vehicle: Vehicle
    kind: str            # NO_IMEI, REFUSED, NOT_FOUND or KEEPS_FAILING
    error: Optional[str]
    status_code: Optional[int]
    failing_since: Optional[float]


class _ObservationsPuller:
    def __init__(self, integration_id: str, session: _Session, config: PullObservationsConfig, deadline: float,
                 send_by: float):
        self.integration_id = integration_id
        self.session = session
        self.config = config
        # After this, no further Gestfrota call is made; the rest waits for the next run.
        self.deadline = deadline
        # After this, no further batch is sent to Gundi; the points not sent are read again next run.
        self.send_by = send_by
        self.shared_names: set = set()  # vehicle names more than one vehicle has
        self.sent = 0
        self.rejected = 0  # observations Gundi rejected one by one, skipped as bad data
        self.split_requests_left = GUNDI_SPLIT_REQUESTS_PER_RUN
        self.dropped = {ZERO_POSITION: 0, OUT_OF_RANGE: 0, AT_OR_BEFORE_CURSOR: 0, DUPLICATE: 0, IN_THE_FUTURE: 0}
        self.unreadable = 0  # track intervals or points that could not be read
        self.unreadable_by_vehicle: Dict[str, int] = {}
        self.unreadable_sample: Optional[str] = None
        # Reported at the end of the run, in at most three warnings (see _report).
        self.failed_this_run: Dict[Tuple[str, Optional[int]], List[Vehicle]] = {}  # (error, status) -> vehicles
        self.problems: List[_Problem] = []
        self.skipped: set = set()  # Gestfrota ids of vehicles that sent nothing this run because they failed
        self.no_imei: set = set()  # Gestfrota ids of vehicles skipped for having no IMEI
        self.causes: Dict[str, Tuple[str, Optional[int]]] = {}  # Gestfrota id -> (where it failed, status)
        self.timed_out: set = set()  # those cut off by the run's time, pulled first next run
        # Batches sent to Gundi whose outcome no worker has taken (see _send), and their vehicles.
        self.in_flight: Dict[asyncio.Future, Vehicle] = {}

    def _time_is_up(self) -> bool:
        return _clock() >= self.deadline

    def label(self, vehicle: Vehicle) -> str:
        """A vehicle's name, with its Gestfrota id when it has none or shares it with another vehicle."""
        if not vehicle.name:
            return f"Gestfrota id {vehicle.id}"
        return f"{vehicle.name} (Gestfrota id {vehicle.id})" if vehicle.name in self.shared_names else vehicle.name

    async def _warn(self, title: str, **data) -> bool:
        """Log a warning and publish it to the activity log; whether it was published."""
        logger.warning("%s (integration %s)", title, self.integration_id)
        try:
            await log_action_activity(integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID,
                                      title=title, level=LogLevel.WARNING, data=data or None)
        except Exception:
            # The warning is in the log above; failing to publish it must not fail the vehicle or the run.
            logger.exception("Could not publish a warning to the activity log (integration %s)", self.integration_id)
            return False
        return True

    # Sending

    async def _post(self, observations: List[dict], progress: "_Progress") -> Tuple[int, Optional[Exception]]:
        """Post observations in requests of OBSERVATIONS_BATCH_SIZE at most; how many Gundi rejected, and why.

        `progress` follows how far through `observations` Gundi has answered, so a send cut off by send-by
        can keep what was accepted (see _save_accepted_part).
        """
        rejected, error = 0, None
        for start in range(0, len(observations), OBSERVATIONS_BATCH_SIZE):
            chunk_rejected, chunk_error = await self._post_chunk(
                observations[start:start + OBSERVATIONS_BATCH_SIZE], progress)
            rejected += chunk_rejected
            error = chunk_error or error
        return rejected, error

    async def _post_chunk(self, chunk: List[dict], progress: "_Progress") -> Tuple[int, Optional[Exception]]:
        # Checked before every request: STOP_SENDING_BEFORE_LIMIT_SECONDS leaves room for one request only.
        if _clock() >= self.send_by:
            raise _SendTimeUp()
        try:
            await send_observations_to_gundi(observations=chunk, integration_id=self.integration_id)
        except Exception as e:
            if source_status_code(e) not in GUNDI_REJECTED_DATA_STATUSES:
                raise
            if len(chunk) == 1:
                progress.rejected_at.append(progress.answered)
                progress.answered += 1
                return 1, e
            if self.split_requests_left < 2:
                # The bad observations can't be told from the good ones this run: hold the batch.
                raise _BatchRejected(e)
            self.split_requests_left -= 2
            half = len(chunk) // 2
            first, first_error = await self._post_chunk(chunk[:half], progress)
            second, second_error = await self._post_chunk(chunk[half:], progress)
            return first + second, second_error or first_error
        self.sent += len(chunk)
        progress.answered += len(chunk)
        progress.accepted += len(chunk)
        return 0, None

    async def _send(self, vehicle: Vehicle, points: List[Point], state: dict, till_ms: int) -> bool:
        """Send the points, saving the cursor after each batch Gundi accepts; False if send-by came first.

        Raises _BatchRejected when Gundi holds a batch (see GUNDI_REJECTED_DATA_STATUSES): the cursor stays
        before it, so it is sent again next run.

        Each batch is sent as a task of its own, shielded from cancellation: when another vehicle's error ends
        the run, a batch Gundi is already taking still has its cursor saved (run() waits for it), rather than
        being sent again next run.
        """
        for batch in _batches(points):
            task = asyncio.ensure_future(self._send_batch(vehicle, batch, state, till_ms))
            # Kept until this worker has the outcome, not just until the task ends: a batch ending while its
            # cancelled worker unwinds is still in the set when run() looks, so a held batch is recorded.
            self.in_flight[task] = vehicle
            try:
                sent = await asyncio.shield(task)
            except asyncio.CancelledError:
                raise  # the worker is cancelled, the batch carries on: run() takes its outcome
            except BaseException:
                self.in_flight.pop(task, None)
                raise
            self.in_flight.pop(task, None)
            if not sent:
                return False
        return True

    async def _send_batch(self, vehicle: Vehicle, batch: List[Point], state: dict, till_ms: int) -> bool:
        observations = [_observation(vehicle, point, self.config.subject_type) for point in batch]
        progress = _Progress()
        expired: Optional[_BatchRejected] = None  # a hold past its 24 h, handled outside the except below
        try:
            rejected, error = await self._post(observations, progress)
            if rejected == len(observations):
                raise _BatchRejected(error)
        except _SendTimeUp:
            await self._save_accepted_part(vehicle, batch, progress, state, till_ms)
            return False
        except asyncio.CancelledError:
            # The runner's limit (it waits for the run to unwind). What Gundi took before isn't sent again;
            # shielded and bounded, so neither a second cancel nor a slow Redis holds the runner up.
            try:
                await asyncio.shield(asyncio.wait_for(
                    self._save_accepted_part(vehicle, batch, progress, state, till_ms), REPORT_STATE_TIMEOUT_SECONDS))
            except (asyncio.TimeoutError, asyncio.CancelledError):
                logger.warning("Could not save vehicle %s's cursor as the run was cancelled (integration %s)",
                               self.label(vehicle), self.integration_id)
            raise
        except _BatchRejected as held:
            held.vehicle, held.state = vehicle, state
            if not self._held_long_enough(state):
                if not _is_time(state.get("held_since")):
                    state["held_since"] = _now()
                    state["held_through"] = batch[-1].timestamp_ms
                # What Gundi took before the batch was held isn't sent again: only the rest is held.
                if not await self._save_accepted_part(vehicle, batch, progress, state, till_ms):
                    await self._save_state(vehicle, state)  # held_since, even when the run then ends
                raise
            expired = held
        except Exception:
            # Any other failure ends the run (Gundi unavailable, say). Gundi may have taken part of the batch
            # first, in a split send: that part isn't sent again.
            await self._save_accepted_part(vehicle, batch, progress, state, till_ms)
            raise
        if expired is not None:
            return await self._skip_held_part(vehicle, batch, progress, state, till_ms, expired.error)
        state.pop("held_since", None)
        state.pop("held_through", None)
        if rejected:
            # Gundi took the rest of the batch, so these are bad data; sent again, they'd be rejected again.
            self.rejected += rejected
            logger.warning("Gundi rejected %s of %s observations of vehicle %s; skipped: %s (integration %s)",
                           rejected, len(observations), self.label(vehicle), error, self.integration_id)
        await self._save_cursor(vehicle, state, batch[-1].timestamp_ms, till_ms)
        return True

    async def _save_state(self, vehicle: Vehicle, state: dict):
        """Save a vehicle's state; a failure is logged, not raised. One vehicle's bookkeeping must not end the
        run for every vehicle: a cursor not saved only means its points are sent again next run, and should
        Redis be down, reading the next vehicle's state fails the run all the same."""
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, state,
                                          source_id=_vehicle_state_id(vehicle))
        except Exception:
            logger.exception("Could not save vehicle %s's state (integration %s)", self.label(vehicle),
                             self.integration_id)

    async def _save_cursor(self, vehicle: Vehicle, state: dict, timestamp_ms: int, till_ms: int):
        # Only after Gundi has accepted the points, so a failure reads them again rather than losing them.
        # Never past the end of the window read: a point dated in the future would otherwise push the next
        # window past now, and nothing would be read until that time came.
        state["cursor"] = min(timestamp_ms, till_ms)
        await self._save_state(vehicle, state)

    async def _save_accepted_part(self, vehicle: Vehicle, batch: List[Point], progress: "_Progress", state: dict,
                                  till_ms: int) -> bool:
        """Keep the part of a batch Gundi answered before the send stopped, so it isn't sent again; whether kept.

        The send stops when send-by comes, or when Gundi holds the batch partway (see GUNDI_REJECTED_DATA_STATUSES).
        Requests go out in time order, so Gundi has answered a leading part of the batch. The cursor moves to
        the last time all of whose points are in that part: points at or before the cursor are not read
        again, so it never stops partway through the points that share a time. Nothing is kept unless Gundi
        accepted some of the kept part (a part it only rejected may be Gundi's fault). The run's counts take
        only the kept part: the rest is sent again next run.
        """
        answered = progress.answered
        kept = answered
        if 0 < answered < len(batch) and batch[answered].timestamp_ms == batch[answered - 1].timestamp_ms:
            shared = batch[answered].timestamp_ms
            kept = next(i for i, point in enumerate(batch) if point.timestamp_ms == shared)
        rejected_kept = sum(1 for position in progress.rejected_at if position < kept)
        accepted_kept = kept - rejected_kept
        self.sent -= progress.accepted - accepted_kept  # sent again next run, and counted then
        if not accepted_kept:
            return False
        self.rejected += rejected_kept
        await self._save_cursor(vehicle, state, batch[kept - 1].timestamp_ms, till_ms)
        return True

    async def _skip_held_part(self, vehicle: Vehicle, batch: List[Point], progress: "_Progress", state: dict,
                              till_ms: int, error: Optional[Exception]) -> bool:
        """A batch held for SKIP_HELD_BATCH_AFTER_SECONDS: skip the points that were held, and send the rest.

        The held points are those up to `held_through`, the last time of the batch first held. Points after it
        arrived since: they were never held, so they are sent again (this run, as a batch of their own), and
        are held in turn if Gundi refuses them. Without `held_through` (a damaged state) the whole batch is
        taken as held. Requests go out in time order, so Gundi has answered a leading part of the batch; any
        of it that Gundi accepted is kept, as in _save_accepted_part.
        """
        held_through = state.get("held_through")
        if not isinstance(held_through, int) or isinstance(held_through, bool):
            held_through = batch[-1].timestamp_ms
        cut = next((i for i, point in enumerate(batch) if point.timestamp_ms > held_through), len(batch))
        answered = kept = progress.answered
        if 0 < answered < len(batch) and batch[answered].timestamp_ms == batch[answered - 1].timestamp_ms:
            shared = batch[answered].timestamp_ms
            kept = next(i for i, point in enumerate(batch) if point.timestamp_ms == shared)
        # The points before `end` are not sent again. Past the held points only as far as Gundi has answered,
        # and only if it accepted some of that part: then its refusals there are bad data. Refused throughout,
        # it may be Gundi's fault, so those points are sent again, and held in turn.
        end = cut
        if kept > cut and any(position not in progress.rejected_at for position in range(cut, kept)):
            end = kept
        accepted_kept = sum(1 for position in range(min(end, answered)) if position not in progress.rejected_at)
        self.sent -= progress.accepted - accepted_kept  # sent again below, and counted then
        skipped = end - accepted_kept
        self.rejected += skipped
        state.pop("held_since", None)
        state.pop("held_through", None)
        if skipped:
            logger.warning("Skipped %s observations of vehicle %s that Gundi has rejected for %s h: %s "
                           "(integration %s)", skipped, self.label(vehicle),
                           SKIP_HELD_BATCH_AFTER_SECONDS // 3600, error, self.integration_id)
        if end:
            await self._save_cursor(vehicle, state, batch[end - 1].timestamp_ms, till_ms)
        else:
            await self._save_state(vehicle, state)
        if end < len(batch):
            # Never held, so not past their 24 h: a refusal now starts their own hold.
            return await self._send_batch(vehicle, batch[end:], state, till_ms)
        return True

    @staticmethod
    def _held_long_enough(state: dict) -> bool:
        since = state.get("held_since")
        return _is_time(since) and _now() - since >= SKIP_HELD_BATCH_AFTER_SECONDS

    # Reading

    def _new_points(self, vehicle: Vehicle, points: List[Point], cursor: Optional[int], till_ms: int) -> List[Point]:
        """The points to send, oldest first: not sent before, not repeated, not yet due, with a usable position."""
        new, seen = [], set()
        for point in points:
            if cursor is not None and point.timestamp_ms <= cursor:
                reason = AT_OR_BEFORE_CURSOR
            elif point.timestamp_ms > till_ms:
                reason = IN_THE_FUTURE
            elif (point.timestamp_ms, point.latitude, point.longitude) in seen:
                reason = DUPLICATE
            else:
                reason = _drop_reason(point)
            if reason:
                self.dropped[reason] += 1
                continue
            seen.add((point.timestamp_ms, point.latitude, point.longitude))
            new.append(point)
        new.sort(key=lambda point: point.timestamp_ms)
        return new

    async def pull_vehicle(self, vehicle: Vehicle):
        if vehicle.imei is None:
            # Its observations would have no source; v1 sent them all as device "None" (plan.md section 0).
            logger.info("Skipped vehicle %s: it has no IMEI (integration %s)", self.label(vehicle),
                        self.integration_id)
            self.skipped.add(vehicle.id)
            self.no_imei.add(vehicle.id)
            self.problems.append(_Problem(vehicle, NO_IMEI, None, None, None))
            return
        if self._time_is_up():
            self.timed_out.add(vehicle.id)
            return
        state = await _saved_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, _vehicle_state_id(vehicle))
        till_ms = int(_now() * 1000)
        cursor = _cursor(state, till_ms)
        if cursor is None and state.get("cursor") is not None:
            # Read again from the lookback: points sent twice are dropped downstream, points skipped are lost.
            # Cleared from the state, so this is logged once rather than every run.
            logger.warning("Ignored vehicle %s's saved cursor %r: it isn't a time up to now (integration %s)",
                           self.label(vehicle), state.pop("cursor"), self.integration_id)
            await self._save_state(vehicle, state)
        oldest_ms = till_ms - self.config.initial_lookback_days * MS_PER_DAY
        # From the newest point sent, so points a vehicle uploads late are still read; never further back
        # than the lookback, so a vehicle silent for weeks doesn't ask for weeks of track.
        from_ms = max(cursor, oldest_ms) if cursor is not None else oldest_ms
        try:
            track = await self.session.call(client.get_track, vehicle.object_id, from_ms, till_ms)
            if track.unreadable:
                self.unreadable += track.unreadable
                self.unreadable_by_vehicle[self.label(vehicle)] = track.unreadable
                self.unreadable_sample = track.sample
                logger.warning("Could not read %s track items of vehicle %s (integration %s)", track.unreadable,
                               self.label(vehicle), self.integration_id)
            points = self._new_points(vehicle, track.points, cursor, till_ms)
            if not await self._send(vehicle, points, state, till_ms):
                self.timed_out.add(vehicle.id)  # the next run carries on from the saved cursor
                # Read, and what was sent accepted: no longer failing, unless a batch is held. Gundi hasn't
                # answered for it again, and its failures count towards the daily report.
                if "held_since" not in state:
                    await self._clear_failures(vehicle, state, ("failures", "failing_since", "last_error"))
                return
        except _OutOfTime:
            self.timed_out.add(vehicle.id)
            return
        except _BatchRejected as e:
            await self._failed(vehicle, state, str(e), e.status_code, REJECTED_BY_GUNDI)
            return
        except GestfrotaError as e:
            if _is_systemic(e):
                raise
            if isinstance(e, _Unauthorized):
                # Only a 401 with evidence that the login works says anything about the account's access.
                cause = UNAUTHORIZED if e.login_works else UNAUTHORIZED_UNCONFIRMED
            elif isinstance(e, GestfrotaForbidden):
                cause = REFUSED_BY_GESTFROTA
            elif isinstance(e, GestfrotaNotFound):
                cause = NOT_FOUND_BY_GESTFROTA
            else:
                cause = FROM_GESTFROTA
            await self._failed(vehicle, state, str(e), getattr(e, "status_code", None), cause)
            return
        await self._clear_failures(vehicle, state, ("failures", "failing_since", "last_error", "held_since",
                                                         "held_through"))

    async def _clear_failures(self, vehicle: Vehicle, state: dict, keys: Tuple[str, ...]):
        """Forget a vehicle's past failures once it has been read, so an old count doesn't make the next
        failure look like a streak (see FAILED_RUNS_BEFORE_DAILY_REPORT)."""
        if any(key in state for key in keys):
            for key in keys:
                state.pop(key, None)
            await self._save_state(vehicle, state)

    async def _failed(self, vehicle: Vehicle, state: dict, error: str, status_code: Optional[int], cause: str):
        """Record a vehicle's failure; it's reported at the end of the run (see _report)."""
        logger.warning("Skipped vehicle %s this run: %s (integration %s)", self.label(vehicle), error,
                       self.integration_id)
        self.skipped.add(vehicle.id)
        self.causes[vehicle.id] = (cause, status_code)
        failures = state.get("failures")
        state["failures"] = (failures if isinstance(failures, int) and not isinstance(failures, bool) else 0) + 1
        since = state.get("failing_since")
        state["failing_since"] = since if _is_time(since) else _now()
        state["last_error"] = error
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, state,
                                          source_id=_vehicle_state_id(vehicle))
        except Exception:
            logger.exception("Could not save vehicle %s's failure count (integration %s)", self.label(vehicle),
                             self.integration_id)
        if cause in (REFUSED_BY_GESTFROTA, NOT_FOUND_BY_GESTFROTA):
            # Neither goes away by retrying, so each is reported daily from the first run.
            kind = REFUSED if cause == REFUSED_BY_GESTFROTA else NOT_FOUND
            self.problems.append(_Problem(vehicle, kind, error, status_code, state["failing_since"]))
        elif state["failures"] > FAILED_RUNS_BEFORE_DAILY_REPORT:
            self.problems.append(_Problem(vehicle, KEEPS_FAILING, error, status_code, state["failing_since"]))
        else:
            self.failed_this_run.setdefault((error, status_code), []).append(vehicle)

    # Reporting: at most three warnings a run

    async def _report(self):
        """The run's warnings: the vehicles that failed this run, those that can't be pulled, unreadable data.

        The first needs no Redis, so it goes first: a slow Redis can't hold it back. The others are
        throttled through Redis; when Redis fails or is slow they are reported rather than hidden.
        """
        if self.failed_this_run:
            await self._report_failed_this_run()
        if self.problems:
            await self._report_problems()
        if self.unreadable:
            await self._report_unreadable()

    async def _report_failed_this_run(self):
        vehicles = sum(len(group) for group in self.failed_this_run.values())
        groups = sorted(self.failed_this_run.items(), key=lambda item: (item[0][0], item[0][1] or 0))
        title = f"Could not read {_plural(vehicles, 'vehicle')} this run; they are read again next run"
        if len(groups) == 1:
            title += f": {groups[0][0][0]}"
        await self._warn(title, vehicles=vehicles, errors=[
            {"error": error, "status_code": status_code, "vehicles": sorted(map(self.label, group))}
            for (error, status_code), group in groups])

    async def _report_problems(self):
        due = await self._not_reported(self.problems)
        if not due:
            return
        reasons = {
            NO_IMEI: "no IMEI in Gestfrota, so its positions have no device to go to",
            REFUSED: "Gestfrota refuses to give its track",
            NOT_FOUND: "Gestfrota answers that it doesn't know this vehicle (HTTP 404)",
            KEEPS_FAILING: f"failed {FAILED_RUNS_BEFORE_DAILY_REPORT} runs or more in a row",
        }
        title = f"{_plural(len(due), 'vehicle')} can't be pulled"
        if len(due) < len(self.problems):
            title += (f"; {len(self.problems) - len(due)} more were reported in the last "
                      f"{REPORT_EVERY_SECONDS // 3600} h")
        details = []
        for problem in sorted(due, key=lambda p: (p.kind, self.label(p.vehicle))):
            detail = {"vehicle": self.label(problem.vehicle), "reason": reasons[problem.kind]}
            if problem.error:
                detail.update(error=problem.error, status_code=problem.status_code)
            if problem.failing_since is not None:
                detail["failing_since"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(problem.failing_since))
            details.append(detail)
        if await self._warn(title, vehicles=details,
                            reported=f"once every {REPORT_EVERY_SECONDS // 3600} h per vehicle, and on the run "
                                     "that first finds it",
                            action="Fix these vehicles in Gestfrota (an IMEI, the account's access), or remove "
                                   "them from the account if they are no longer tracked."):
            await self._mark_reported(due)

    async def _not_reported(self, problems: List[_Problem]) -> List[_Problem]:
        """The problems not reported within REPORT_EVERY_SECONDS. Should Redis fail or be slow, all of them."""
        async def reported(problem: _Problem) -> bool:
            try:
                return bool(await state_manager.get_state(
                    self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                    source_id=_reported_source_id(problem.kind, problem.vehicle)))
            except Exception:
                logger.exception("Could not check when vehicle %s was last reported (integration %s); "
                                 "reporting it.", self.label(problem.vehicle), self.integration_id)
                return False

        try:
            flags = await asyncio.wait_for(asyncio.gather(*map(reported, problems)), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out checking which vehicles were reported (integration %s); reporting all.",
                           self.integration_id)
            return list(problems)
        return [problem for problem, flag in zip(problems, flags) if not flag]

    async def _mark_reported(self, problems: List[_Problem]):
        """Mark problems reported for REPORT_EVERY_SECONDS; any not marked are reported again next run."""
        try:
            results = await asyncio.wait_for(asyncio.gather(
                *(state_manager.set_if_absent(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                              ttl_seconds=REPORT_EVERY_SECONDS,
                                              source_id=_reported_source_id(problem.kind, problem.vehicle))
                  for problem in problems), return_exceptions=True), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out marking vehicles reported (integration %s); they are reported again next run.",
                           self.integration_id)
            return
        for problem, result in zip(problems, results):
            if isinstance(result, Exception):
                logger.error("Could not mark vehicle %s reported (integration %s); it is reported again next run.",
                             self.label(problem.vehicle), self.integration_id, exc_info=result)

    async def _report_unreadable(self):
        try:
            last = await asyncio.wait_for(state_manager.get_state(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=UNREADABLE_REPORT_SOURCE_ID),
                REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            logger.exception("Could not check when unreadable track data was last reported (integration %s); "
                             "reporting it.", self.integration_id)
            last = {}
        if not isinstance(last, dict):
            last = {}
        at, count = last.get("at"), last.get("count")
        recent = isinstance(at, (int, float)) and 0 <= _now() - at < REPORT_EVERY_SECONDS
        jumped = isinstance(count, int) and self.unreadable >= UNREADABLE_REPORT_JUMP * max(count, 1)
        if recent and not jumped:
            return
        title = (f"Gestfrota sent {_plural(self.unreadable, 'track item')} v2 couldn't read; they were skipped, "
                 "and the rest of each vehicle's track was sent")
        if await self._warn(title, items=self.unreadable, by_vehicle=dict(sorted(self.unreadable_by_vehicle.items())),
                            sample=self.unreadable_sample,
                            reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h, sooner if the count "
                                     f"grows {UNREADABLE_REPORT_JUMP}-fold"):
            try:
                await asyncio.wait_for(state_manager.set_state(
                    self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"at": _now(), "count": self.unreadable},
                    source_id=UNREADABLE_REPORT_SOURCE_ID), REPORT_STATE_TIMEOUT_SECONDS)
            except Exception:
                logger.exception("Could not record the unreadable-data report (integration %s)", self.integration_id)

    # The run

    async def _save_resume_point(self, vehicles: List[Vehicle], finished: set):
        """Record the first vehicle not finished, so the next run starts with it; kept even when the run fails."""
        resume = next((vehicle.id for vehicle in vehicles if vehicle.id not in finished), None)
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"vehicle": resume},
                                          source_id=RESUME_SOURCE_ID)
        except Exception:
            logger.exception("Could not save where integration %s's pull stopped; the next run starts from the top.",
                             self.integration_id)

    async def run(self, vehicles: List[Vehicle]) -> dict:
        queue = deque(vehicles)
        started: set = set()
        finished: set = set()

        async def worker():
            while queue and not self._time_is_up():
                vehicle = queue.popleft()
                started.add(vehicle.id)
                await self.pull_vehicle(vehicle)
                if vehicle.id not in self.timed_out:
                    finished.add(vehicle.id)

        try:
            tasks = [asyncio.ensure_future(worker()) for _ in range(min(VEHICLE_CONCURRENCY, len(vehicles)) or 1)]
            try:
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            except asyncio.CancelledError:
                # The runner's limit: nothing more is waited for, batches being sent included.
                for task in [*tasks, *self.in_flight]:
                    task.cancel()
                # Let them unwind before the resume point is saved and the lock released.
                await asyncio.gather(*tasks, *self.in_flight, return_exceptions=True)
                raise
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            # One vehicle's error ended the run: the batches other vehicles were sending finish and save their
            # cursors (their workers no longer wait for them), so Gundi doesn't get them again next run.
            orphaned = list(self.in_flight.items())
            results = await asyncio.gather(*(task for task, _ in orphaned), return_exceptions=True)
            for (_, vehicle), result in zip(orphaned, results):
                # A batch Gundi held after its worker was cancelled: recorded as the worker would have.
                if isinstance(result, _BatchRejected) and result.vehicle is not None:
                    await self._failed(result.vehicle, result.state, str(result), result.status_code,
                                       REJECTED_BY_GUNDI)
                elif isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                    # Not the error the run ends with, but worth seeing: Gundi failing too, say.
                    logger.error("Sending vehicle %s's observations failed as the run was ending (integration %s)",
                                 self.label(vehicle), self.integration_id, exc_info=result)
            # Every failed worker's error is read, so asyncio doesn't report the others as never retrieved.
            errors = [task.exception() for task in done if not task.cancelled() and task.exception()]
            # Reported even when the run then fails, as those vehicles were skipped all the same.
            try:
                await asyncio.wait_for(self._report(), REPORT_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                logger.warning("Ran out of time reporting the skipped vehicles (integration %s); vehicles not yet "
                               "reported are reported on a later run.", self.integration_id)
            except Exception:
                # The report is about the run; it must not fail it, or hide the error that ended it.
                logger.exception("Could not report the skipped vehicles (integration %s)", self.integration_id)
            if errors:
                raise errors[0]
        finally:
            await self._save_resume_point(vehicles, finished)

        # Vehicles without an IMEI don't count: that's the account's data, reported once a day, not a
        # failure to read Gestfrota, and failing every run for it would keep the connection marked unhealthy.
        reached = started - self.timed_out - self.no_imei
        if reached and reached <= self.skipped:
            self._fail_every_vehicle(reached, len(vehicles))
        return {
            "vehicles": len(vehicles),
            "observations_sent": self.sent,
            "observations_rejected": self.rejected,
            "dropped": dict(self.dropped),
            "unreadable_track_items": self.unreadable,
            "vehicles_skipped": len(self.skipped),
            "vehicles_left_for_next_run": len(vehicles) - len(finished),
        }


    def _fail_every_vehicle(self, reached: set, vehicles: int):
        """Fail a run in which every vehicle it reached failed, naming where the failures came from.

        Such a run sends nothing, so it fails visibly, as Druid's does. A refusal by Gestfrota is the
        account's access, and a rejection by Gundi isn't Gestfrota's fault, so neither is reported as a bad
        response from Gestfrota.
        """
        causes = {self.causes.get(vehicle_id, (FROM_GESTFROTA, None)) for vehicle_id in reached}
        kinds = {cause for cause, _ in causes}
        counted = f"{len(reached)} of {vehicles}"
        if kinds == {REFUSED_BY_GESTFROTA}:
            status_codes = sorted({status for _, status in causes if status})
            raise IntegrationAuthError(
                f"Gestfrota refuses the track of every vehicle this run reached ({counted}): check the account's "
                "access in Gestfrota.", status_code=status_codes[0] if len(status_codes) == 1 else None)
        if kinds == {NOT_FOUND_BY_GESTFROTA}:
            # Not the account's access: Gestfrota listed the vehicles, then answered it doesn't know them.
            raise IntegrationBadResponseError(
                f"Gestfrota answers HTTP 404 for the track of every vehicle this run reached ({counted}), although "
                "it lists them; see the warnings above.", status_code=404)
        if UNAUTHORIZED in kinds and kinds <= {UNAUTHORIZED, UNAUTHORIZED_UNCONFIRMED}:
            # Every vehicle got 401, some with a token from a login that had just been accepted.
            raise IntegrationAuthError(
                f"Gestfrota answers HTTP 401 for every vehicle this run reached ({counted}), although it accepts "
                "the login: check the account's API access in Gestfrota.", status_code=401)
        if kinds == {REJECTED_BY_GUNDI}:
            raise IntegrationError(f"Gundi rejected the observations of every vehicle this run reached ({counted}); "
                                   "see the warnings above.")
        raise IntegrationBadResponseError(
            f"Every vehicle this run reached failed ({counted}); see the warnings above for why.")


def _in_resume_order(vehicles: List[Vehicle], resume: Optional[str]) -> List[Vehicle]:
    """The vehicles, starting with the one an earlier run didn't finish."""
    ids = [vehicle.id for vehicle in vehicles]
    if resume not in ids:
        return list(vehicles)
    start = ids.index(resume)
    return vehicles[start:] + vehicles[:start]


def _shared_names(vehicles: List[Vehicle]) -> set:
    names: Dict[str, int] = {}
    for vehicle in vehicles:
        if vehicle.name:
            names[vehicle.name] = names.get(vehicle.name, 0) + 1
    return {name for name, count in names.items() if count > 1}


async def _pull_observations(integration_id: str, credentials: Credentials, config: PullObservationsConfig,
                             deadline: float, send_by: float) -> dict:
    # A stale pooled connection fails as GestfrotaConnectionError, which is retried on a fresh one.
    async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
        return await _pull_with(_Session(integration_id, credentials, http), integration_id, config, deadline,
                                send_by)


async def _pull_with(session: _Session, integration_id: str, config: PullObservationsConfig,
                     deadline: float, send_by: float) -> dict:
    puller = _ObservationsPuller(integration_id, session, config, deadline, send_by)
    try:
        try:
            vehicles = await session.call(client.get_vehicles)
        except (GestfrotaForbidden, _Unauthorized) as e:
            # v1 logged this and reported success; v2 fails visibly (plan.md section 2). A 401 here came after
            # a new login (the list is the run's first request), so the login works and the list is refused.
            raise IntegrationAuthError(
                f"The Gestfrota account may not list its vehicles (HTTP {e.status_code}): check the account's "
                "access in Gestfrota.", status_code=e.status_code) from e
        if vehicles.unreadable:
            logger.warning("Skipped %s vehicle records without an id (integration %s)", vehicles.unreadable,
                           integration_id)
        puller.shared_names = _shared_names(list(vehicles))
        resume = (await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, RESUME_SOURCE_ID)).get("vehicle")
        # From here, not for the vehicle list: past the deadline, a vehicle's call ends rather than the run.
        session.deadline = deadline
        result = await puller.run(_in_resume_order(list(vehicles), resume))
        return {**result, "vehicle_records_unreadable": vehicles.unreadable}
    except GestfrotaError as e:
        raise _as_integration_error(e) from e


@action_title("Pull Observations")
@crontab_schedule("*/10 * * * *")
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    """Pull the track of every vehicle on the Gestfrota account into Gundi."""
    credentials = _get_credentials(integration)
    integration_id = str(integration.id)
    locked_at = _clock()
    if ephemeral_run.get():
        # Nothing is written on the ephemeral path, so the lock could never be taken (set_if_absent answers
        # False): run unlocked. An ephemeral run has its own synthetic integration id, so nothing overlaps it.
        deadline, send_by = _deadlines(locked_at)
        return await _pull_observations(integration_id, credentials, action_config, deadline, send_by)
    if not await state_manager.set_if_absent(
            integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=RUN_LOCK_SOURCE_ID,
            ttl_seconds=settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS):
        logger.info("A previous pull for integration %s is still running; skipping this run.", integration_id)
        return {"skipped": "A previous pull for this integration is still running."}
    try:
        deadline, send_by = _deadlines(locked_at)
        return await _pull_observations(integration_id, credentials, action_config, deadline, send_by)
    finally:
        try:
            # Only release the lock while it can't expire before the delete is done; past that, a later run
            # may hold it, and deleting it would let a third run overlap that one.
            release_by = settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS - RUN_LOCK_RELEASE_SECONDS
            if _clock() - locked_at < release_by:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=RUN_LOCK_SOURCE_ID)
        except Exception:
            logger.exception("Could not release the pull lock for integration %s; it expires on its own.",
                             integration_id)
