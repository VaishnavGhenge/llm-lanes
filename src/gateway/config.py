"""The operator's rules: which providers exist, and what to try for each model name."""

import os
from decimal import Decimal
from pathlib import Path
from typing import Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Limit(Strict):
    requests: int = Field(gt=0)
    per_seconds: float = Field(gt=0)


class Queue(Strict):
    max_waiting: int = Field(default=1000, ge=0)
    # Batch gets this share of the places while live requests are also waiting.
    batch_share: float = Field(default=0.1, ge=0, lt=1)


class Shared(Strict):
    """Several gateways count together in Redis."""

    redis_url_env: str = "REDIS_URL"
    # Without Redis, each gateway uses one part in this many of every limit.
    gateways: int = Field(ge=1)


class Price(Strict):
    """US dollars."""

    input_per_million: Decimal = Field(ge=0)
    output_per_million: Decimal = Field(ge=0)


class Records(Strict):
    """Where to write down what every answer cost."""

    to: Literal["postgres", "kafka"]
    address_env: str
    topic: str = "usage"


class Provider(Strict):
    base_url: str
    api_key_env: str | None = None
    limits: dict[str, Limit] = {}
    prices: dict[str, Price] = {}

    def headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.api_key_env:
            headers["Authorization"] = f"Bearer {os.environ[self.api_key_env]}"
        return headers


class Target(Strict):
    provider: str
    model: str
    different_model: bool = False

    @property
    def base_model(self) -> str:
        return self.model.rsplit("/", 1)[-1]


class Route(Strict):
    targets: tuple[Target, ...] = Field(alias="try", min_length=1)
    max_wait_ms: int = Field(default=3000, ge=0)
    batch_max_wait_ms: int = Field(default=60_000, ge=0)
    first_token_timeout_ms: int = Field(default=10_000, gt=0)

    @model_validator(mode="after")
    def model_changes_are_declared(self) -> Self:
        wanted = self.targets[0].base_model
        for target in self.targets[1:]:
            if target.base_model != wanted and not target.different_model:
                raise ValueError(
                    f"{target.provider}/{target.model} is not {wanted}: "
                    "set different_model: true to allow it as a fallback"
                )
        return self

    @property
    def tiers(self) -> list[list[Target]]:
        same = [t for t in self.targets if not t.different_model]
        different = [t for t in self.targets if t.different_model]
        return [tier for tier in (same, different) if tier]


class Config(Strict):
    providers: dict[str, Provider]
    routes: dict[str, Route]
    queue: Queue = Queue()
    shared: Shared | None = None
    records: Records | None = None

    @model_validator(mode="after")
    def routes_can_be_served(self) -> Self:
        for name, route in self.routes.items():
            for target in route.targets:
                provider = self.providers.get(target.provider)
                if provider is None:
                    raise ValueError(f"route {name}: unknown provider {target.provider}")
                if provider.api_key_env and not os.getenv(provider.api_key_env):
                    raise ValueError(f"route {name}: {provider.api_key_env} is not set")
        if self.shared and not os.getenv(self.shared.redis_url_env):
            raise ValueError(f"shared: {self.shared.redis_url_env} is not set")
        if self.records and not os.getenv(self.records.address_env):
            raise ValueError(f"records: {self.records.address_env} is not set")
        return self


def load_config(path: str | Path) -> Config:
    return Config.model_validate(yaml.safe_load(Path(path).read_text()))
