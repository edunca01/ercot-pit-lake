"""Typed access to ``config.yaml`` and environment.

Nothing else in the package reads YAML or ``os.environ`` directly; this module is the single
place where product IDs, endpoints, the lake root and credentials are resolved. The lake
layout itself is fixed by ``ercot_lake.contract`` and is not configurable.
"""

from __future__ import annotations

import json
import os
from functools import lru_cache
from pathlib import Path
from typing import Literal

import yaml
from dotenv import load_dotenv
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, SecretStr, model_validator

from ercot_lake.contract import Table

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = REPO_ROOT / "config.yaml"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class AuthConfig(_Strict):
    token_url: str
    client_id: str
    scope: str


class ErcotConfig(_Strict):
    api_base: str
    archive_base: str
    auth: AuthConfig
    page_size: int = Field(gt=0, le=1000)
    timeout_s: float = Field(gt=0)
    max_retries: int = Field(ge=0)
    # Scheduled runs give up well inside the polling interval; the next run is the retry.
    live_max_retries: int = Field(default=3, ge=0)
    # ... and each of their requests, retries included, stops within this many seconds, so a
    # slow ERCOT cannot hold a run past the next one and pile runs up.
    live_request_budget_s: float = Field(default=45.0, gt=0)
    min_interval_s: float = Field(default=0.0, ge=0)


class LakeConfig(_Strict):
    root: str

    @property
    def is_s3(self) -> bool:
        return self.root.startswith("s3://")


class StateConfig(_Strict):
    backend: Literal["local", "dynamodb"]
    local_dir: str
    dynamodb_table: str


TimeStyle = Literal["hour_ending", "hour_interval", "sced_timestamp"]

# Canonical columns a declaration must provide, by how ERCOT expresses time and by table.
TIME_COLUMNS: dict[str, tuple[str, ...]] = {
    "hour_ending": ("delivery_date", "hour_ending"),
    "hour_interval": ("delivery_date", "delivery_hour", "delivery_interval"),
    "sced_timestamp": ("sced_timestamp",),
}
_TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "spp": ("settlement_point", "price_mwh"),
    "mcpc": ("as_type", "mcpc_mw"),
    "series": (),  # the value columns are named in `series`
}


class TransformDecl(_Strict):
    """How to read one ERCOT report, declared instead of coded.

    ``columns`` maps each canonical name to its ``[API field, archive CSV header]``; ``null``
    where a format lacks the column. The lists are exhaustive: a source column that is not
    declared, or a declared one that is missing, is schema drift.
    """

    time: TimeStyle
    columns: dict[str, tuple[str | None, str | None]]
    # series tables: canonical value column -> published series name (`<report>:<column>`)
    series: dict[str, str] | None = None
    # keep only rows where this canonical Y/N column is Y (e.g. the load report's in-use model)
    keep_flag: str | None = None
    # spp tables: keep only settlement points with these prefixes (raw keeps everything)
    keep_point_prefixes: tuple[str, ...] | None = None

    @model_validator(mode="after")
    def _consistent(self) -> TransformDecl:
        missing = [c for c in TIME_COLUMNS[self.time] if c not in self.columns]
        if missing:
            msg = f"time style {self.time} needs columns {missing}"
            raise ValueError(msg)
        for canonical, (api, csv) in self.columns.items():
            if api is None and csv is None:
                msg = f"column {canonical!r} is in neither format"
                raise ValueError(msg)
        for fmt in (0, 1):
            names = [n for pair in self.columns.values() if (n := pair[fmt]) is not None]
            dupes = sorted({n for n in names if names.count(n) > 1})
            if dupes:
                msg = f"source columns declared twice: {dupes}"
                raise ValueError(msg)
        referenced = [*(self.series or {}), *([self.keep_flag] if self.keep_flag else [])]
        unknown = [c for c in referenced if c not in self.columns]
        if unknown:
            msg = f"series/keep_flag name undeclared columns: {unknown}"
            raise ValueError(msg)
        return self


class Product(_Strict):
    key: str
    name: str
    archive_id: str
    endpoint: str
    # A second ERCOT archive with the same prices, read by backfill only (never polled).
    fallback_archive_id: str | None = None
    table: Table
    cadence: Literal["daily", "hourly", "15min", "5min"]
    interval_minutes: int
    post_time_ct: str
    schedule: str
    date_params: tuple[str, str]
    initial_lookback_hours: int = Field(gt=0)
    # A scheduled run lists this far behind the watermark and takes the postings the lake lacks:
    # ERCOT sometimes lists a posting only after a later-stamped one was ingested.
    lookback_min: int = Field(default=60, ge=0)
    # Newest posting older than this (minutes) = stale: counted into StaleProducts, which alarms.
    stale_after_min: int = Field(gt=0)
    # First interval (posting hour for hourly reports) the lake is expected to hold; earlier
    # ones are not gaps. None: history is backfilled, every interval counts.
    collected_from: AwareDatetime | None = None
    transform: TransformDecl

    @model_validator(mode="after")
    def _transform_fits_table(self) -> Product:
        t = self.transform
        missing = [c for c in _TABLE_COLUMNS[self.table] if c not in t.columns]
        if missing:
            msg = f"{self.key}: a {self.table} transform needs columns {missing}"
            raise ValueError(msg)
        if (self.table == "series") != bool(t.series):
            msg = f"{self.key}: `series` is required for series tables and only for them"
            raise ValueError(msg)
        if t.keep_point_prefixes is not None and self.table != "spp":
            msg = f"{self.key}: keep_point_prefixes applies to spp tables only"
            raise ValueError(msg)
        return self


WATCH_BUCKETS_ENV = "WATCH_BUCKETS"
LAKE_OWNER = "ercot-pit-lake"


def _one_bucket_source(bucket: str | None, bucket_parameter: str | None) -> None:
    if bucket is not None and bucket_parameter is not None:
        msg = "give `bucket` or `bucket_parameter`, not both"
        raise ValueError(msg)


def resolve_bucket(bucket: str | None, bucket_parameter: str | None) -> str | None:
    """The bucket an entry reads: its literal ``bucket``, else the bucket the deployment resolved
    for ``bucket_parameter`` (a JSON object ``{parameter name: bucket}`` in ``WATCH_BUCKETS``,
    written by Terraform), else None for the lake's own bucket. A parameter that was not
    resolved is an error, never the lake's bucket."""
    if bucket_parameter is None:
        return bucket
    try:
        resolved = json.loads(os.environ.get(WATCH_BUCKETS_ENV) or "{}")[bucket_parameter]
    except (KeyError, ValueError, TypeError):
        msg = f"bucket_parameter {bucket_parameter!r} was not resolved (no {WATCH_BUCKETS_ENV})"
        raise ValueError(msg) from None
    if not isinstance(resolved, str) or not resolved:
        msg = f"bucket_parameter {bucket_parameter!r} resolved to no bucket name"
        raise ValueError(msg)
    return resolved


class ExtraWatch(_Strict):
    """Something outside this pipeline whose heartbeat freshness also watches: a JSON object
    holding an ISO timestamp. Stale, missing or unreadable, it fires its own alarm (one per
    watch, on its FreshnessMinutes series) and never counts into StaleProducts.
    The pipeline knows only the object's location, never what system writes it."""

    name: str = Field(pattern=r"^[a-z0-9][a-z0-9-]*$")  # the metric dimension and log label
    key: str  # object key, relative to the lake root unless a bucket is given
    field: str  # the JSON field with an ISO 8601 timestamp (an offset, or UTC is assumed)
    stale_after_min: int = Field(gt=0)
    bucket: str | None = None  # another bucket this deployment may read
    # Alternative to `bucket`: the SSM parameter holding the bucket name, so a public config
    # need not name it. Terraform resolves it and grants the read (see WATCH_BUCKETS_ENV).
    bucket_parameter: str | None = None
    # The repository that owns the watched object, named in the alarm so the reader knows whom
    # it concerns. Required for an object in another bucket; this lake by default.
    owner: str = Field(default=LAKE_OWNER, pattern=r"^[a-z0-9][a-z0-9-]*$")

    @model_validator(mode="after")
    def _one_source(self) -> ExtraWatch:
        _one_bucket_source(self.bucket, self.bucket_parameter)
        if (self.bucket or self.bucket_parameter) and "owner" not in self.model_fields_set:
            msg = f"{self.name}: `owner` is required for a watch outside the lake's bucket"
            raise ValueError(msg)
        return self

    def resolved_bucket(self) -> str | None:
        return resolve_bucket(self.bucket, self.bucket_parameter)

    def where(self) -> str:
        return f"{self.bucket_parameter or self.bucket or 'lake'}:{self.key}"


class ReportSection(_Strict):
    """A section of the daily report that another system fills: a JSON object with optional
    string lists ``problems`` (join "needs attention"), ``kpis`` (Slack and email) and
    ``lines`` (email only). A missing object skips the section."""

    title: str
    key: str  # object key, relative to the lake root unless a bucket is given
    bucket: str | None = None
    bucket_parameter: str | None = None  # as for ExtraWatch

    @model_validator(mode="after")
    def _one_source(self) -> ReportSection:
        _one_bucket_source(self.bucket, self.bucket_parameter)
        return self

    def resolved_bucket(self) -> str | None:
        return resolve_bucket(self.bucket, self.bucket_parameter)

    def where(self) -> str:
        return f"{self.bucket_parameter or self.bucket or 'lake'}:{self.key}"


class Settings(_Strict):
    ercot: ErcotConfig
    lake: LakeConfig
    state: StateConfig
    products: dict[str, Product]
    extra_watches: list[ExtraWatch] = []
    report_sections: list[ReportSection] = []

    @model_validator(mode="after")
    def _watch_names_are_unique(self) -> Settings:
        names = [w.name for w in self.extra_watches]
        dupes = sorted({n for n in names if names.count(n) > 1})
        if dupes:
            msg = f"extra_watches names repeat: {dupes}"
            raise ValueError(msg)
        return self

    def product(self, key: str) -> Product:
        try:
            return self.products[key]
        except KeyError:
            known = ", ".join(sorted(self.products))
            msg = f"unknown product {key!r}; known: {known}"
            raise KeyError(msg) from None


class Credentials(_Strict):
    username: str
    password: SecretStr
    subscription_key: SecretStr


def load_settings(path: Path | None = None) -> Settings:
    """Parse config.yaml and apply env overrides.

    These are the only knobs that differ between a laptop and a deployment; everything else
    comes from ``config.yaml`` in the image:

    - ``CONFIG_PATH``: another config file
    - ``LAKE_ROOT``: ``lake.root``
    - ``STATE_BACKEND``, ``STATE_DIR``, ``STATE_TABLE``: the ``state`` fields
    """
    load_dotenv(REPO_ROOT / ".env")
    cfg_path = path or Path(os.environ.get("CONFIG_PATH", DEFAULT_CONFIG_PATH))
    with cfg_path.open() as fh:
        raw = yaml.safe_load(fh)

    products = {k: Product(key=k, **v) for k, v in raw.pop("products").items()}
    lake_raw = dict(raw.pop("lake"))
    if lake_root := os.environ.get("LAKE_ROOT"):
        lake_raw["root"] = lake_root
    state_raw = dict(raw.pop("state"))
    if state_backend := os.environ.get("STATE_BACKEND"):
        state_raw["backend"] = state_backend
    if state_dir := os.environ.get("STATE_DIR"):
        state_raw["local_dir"] = state_dir
    if state_table := os.environ.get("STATE_TABLE"):
        state_raw["dynamodb_table"] = state_table
    return Settings(
        products=products,
        lake=LakeConfig(**lake_raw),
        state=StateConfig(**state_raw),
        **raw,
    )


class ReportTargets(_Strict):
    """Where the deployed daily report reads from and sends to (set on the Lambda by Terraform).
    Both topics are optional: a deployment may have no Slack, no email, or neither."""

    ingest_function: str
    ingest_log_group: str
    alarm_prefix: str = "ercot"
    email_topic: str | None = None
    slack_topic: str | None = None


def load_report_targets() -> ReportTargets:
    """``INGEST_FUNCTION_NAME``, ``INGEST_LOG_GROUP``, ``ALARM_PREFIX``, ``ALERTS_TOPIC_ARN`` and
    ``ACTIONS_TOPIC_ARN``; an empty topic variable means that channel is not deployed."""
    return ReportTargets(
        ingest_function=os.environ["INGEST_FUNCTION_NAME"],
        ingest_log_group=os.environ["INGEST_LOG_GROUP"],
        alarm_prefix=os.environ.get("ALARM_PREFIX") or "ercot",
        email_topic=os.environ.get("ALERTS_TOPIC_ARN") or None,
        slack_topic=os.environ.get("ACTIONS_TOPIC_ARN") or None,
    )


_CRED_ENV = ("ERCOT_USERNAME", "ERCOT_PASSWORD", "ERCOT_SUBSCRIPTION_KEY")
_CRED_KEYS = ("username", "password", "subscription_key")


def load_credentials() -> Credentials:
    """Resolve ERCOT credentials.

    Order: the three ``ERCOT_*`` env vars (``.env`` on a laptop), else the Secrets Manager
    secret named by ``ERCOT_SECRET_ID`` (the deployed Lambda; the value is entered in the
    console by hand and never passes through git or Terraform state). Anything else is an
    error: credentials are never read from a file in the image.
    """
    load_dotenv(REPO_ROOT / ".env")
    if all(os.environ.get(k) for k in _CRED_ENV):
        return Credentials(
            username=os.environ["ERCOT_USERNAME"],
            password=SecretStr(os.environ["ERCOT_PASSWORD"]),
            subscription_key=SecretStr(os.environ["ERCOT_SUBSCRIPTION_KEY"]),
        )
    if secret_id := os.environ.get("ERCOT_SECRET_ID"):
        return _credentials_from_secret(secret_id)
    missing = [k for k in _CRED_ENV if not os.environ.get(k)]
    msg = (
        f"missing ERCOT credentials: set {', '.join(missing)} (see .env.example) or ERCOT_SECRET_ID"
    )
    raise RuntimeError(msg)


@lru_cache(maxsize=1)
def _credentials_from_secret(secret_id: str) -> Credentials:  # pragma: no cover  (AWS only)
    """One Secrets Manager read per container lifetime; the value is ``{username, password,
    subscription_key}`` as JSON."""
    import boto3  # noqa: PLC0415  (only the deployed path needs the AWS SDK)

    client = boto3.client("secretsmanager")
    text = client.get_secret_value(SecretId=secret_id)["SecretString"]
    return credentials_from_json(text, source=secret_id)


def credentials_from_json(text: str, *, source: str) -> Credentials:
    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        msg = f"secret {source!r} is not JSON"
        raise RuntimeError(msg) from exc
    missing = [k for k in _CRED_KEYS if not obj.get(k)]
    if missing:
        msg = f"secret {source!r} is missing keys: {', '.join(missing)}"
        raise RuntimeError(msg)
    return Credentials(
        username=obj["username"],
        password=SecretStr(obj["password"]),
        subscription_key=SecretStr(obj["subscription_key"]),
    )


@lru_cache(maxsize=1)
def settings() -> Settings:
    return load_settings()
