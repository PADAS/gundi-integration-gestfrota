from pydantic import Field, SecretStr, validator

from app.services.utils import GlobalUISchemaOptions
from .core import AuthActionConfiguration, ExecutableActionMixin, PullActionConfiguration

# How far back a vehicle's track is read the first time it is seen, as in Gundi v1.
DEFAULT_LOOKBACK_DAYS = 4


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    username: str = Field(
        ...,
        title="Username",
        description="The username of the Gestfrota account the vehicles are registered to.",
    )
    password: SecretStr = Field(
        ...,
        title="Password",
        description="The password of the Gestfrota account.",
        format="password",
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["username", "password"],
    )

    @validator("username")
    def username_is_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("the username must not be blank")
        # A username pasted with a space or a newline at either end would be refused as wrong credentials.
        return value.strip()

    @validator("password")
    def password_is_not_blank(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value():
            raise ValueError("the password must not be blank")
        return value


class PullObservationsConfig(PullActionConfiguration):
    initial_lookback_days: int = Field(
        DEFAULT_LOOKBACK_DAYS,
        title="Days of history for new vehicles",
        ge=1,
        le=7,
        description=(
            "The first time a vehicle is seen, how many days of its track to bring in. After that, each run "
            "reads on from the vehicle's newest position, going back no further than this."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "initial_lookback_days"],
    )
