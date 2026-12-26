from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All settings come from RELAY_* environment variables (or a .env file)."""

    model_config = SettingsConfigDict(env_prefix="RELAY_", env_file=".env", extra="ignore")

    database_url: str
    redis_url: str
    # Comma-separated. The first encryption key encrypts; every key can decrypt (key rotation).
    api_keys: str
    encryption_keys: str

    db_pool_size: int = 10
    log_level: str = "INFO"

    # Delivery
    worker_concurrency: int = Field(256, ge=1)
    endpoint_concurrency: int = Field(64, ge=1)  # per worker; one slow client can't hog it
    request_timeout_s: float = Field(10.0, gt=0)
    lease_s: float = Field(30.0, gt=0)
    metrics_port: int = 0  # worker only; 0 disables

    # Retries: exponential backoff with jitter, capped
    max_attempts: int = Field(12, ge=1)
    backoff_base_s: float = Field(5.0, gt=0)
    backoff_cap_s: float = Field(6 * 3600, gt=0)
    max_age_s: float = Field(3 * 24 * 3600, gt=0)  # undelivered for this long -> dead letter

    # Recovery sweep
    sweeper_enabled: bool = True
    sweep_interval_s: float = Field(1.0, gt=0)
    sweep_batch: int = Field(2000, ge=1)
    requeue_after_s: float = Field(30.0, gt=0)  # queued but unclaimed rows are pushed again

    # Circuit breaker, per endpoint
    breaker_threshold: int = Field(20, ge=1)
    breaker_cooldown_s: float = Field(30.0, gt=0)

    # Outbound safety. Both must stay False in production.
    allow_http: bool = False
    allow_private_networks: bool = False

    max_payload_bytes: int = 256 * 1024
    secret_overlap_s: float = 24 * 3600

    @model_validator(mode="after")
    def _check(self):
        # A live request must never outlast its lease, or two workers could send at once.
        if self.lease_s < self.request_timeout_s + 5:
            raise ValueError("RELAY_LEASE_S must be at least RELAY_REQUEST_TIMEOUT_S + 5")
        if not self.api_key_list:
            raise ValueError("RELAY_API_KEYS must contain at least one key")
        return self

    @property
    def api_key_list(self) -> list[str]:
        return [k.strip() for k in self.api_keys.split(",") if k.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
