import time
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import pytest

from relay.backoff import parse_retry_after, retry_delay
from relay.config import Settings
from relay.crypto import SecretBox, new_secret, sign, signed_headers, verify
from relay.urlguard import SafeResolver, UnsafeURL, check_url


def test_signature_matches_the_standard_webhooks_reference_vector():
    assert (
        sign(
            "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
            "msg_p5jXN8AQM9LWM0D4loKWxJek",
            1614265330,
            b'{"test": 2432232314}',
        )
        == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
    )


def test_verify_rejects_tampering_and_stale_requests():
    secret, body = new_secret(), b'{"amount":100}'
    headers = signed_headers([secret], "evt_1", body)
    assert verify(secret, headers, body)
    assert not verify(secret, headers, b'{"amount":999}')
    assert not verify(new_secret(), headers, body)
    assert not verify(secret, headers | {"webhook-id": "evt_2"}, body)
    assert not verify(secret, {}, body)
    old = int(time.time()) - 3600
    stale = {
        "webhook-id": "evt_1",
        "webhook-timestamp": str(old),
        "webhook-signature": sign(secret, "evt_1", old, body),
    }
    assert not verify(secret, stale, body)


def test_encryption_key_rotation():
    from cryptography.fernet import Fernet

    old, new = Fernet.generate_key().decode(), Fernet.generate_key().decode()
    token = SecretBox(old).encrypt("whsec_x")
    assert "whsec_x" not in token
    assert SecretBox(f"{new},{old}").decrypt(token) == "whsec_x"


def test_backoff_grows_and_is_capped():
    for attempt, ceiling in [(1, 5), (2, 10), (5, 80), (500, 3600)]:
        for _ in range(50):
            assert ceiling / 2 <= retry_delay(attempt, 5, 3600) <= ceiling


def test_retry_after():
    assert parse_retry_after("120") == 120
    soon = format_datetime(datetime.now(UTC) + timedelta(seconds=60), usegmt=True)
    assert 55 < parse_retry_after(soon) <= 60
    for bad in (None, "", "soon", "-5", "²"):
        assert parse_retry_after(bad) is None


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com/x",
        "ftp://example.com",
        "https://user:pw@example.com",
        "https://localhost/x",
        "https://127.0.0.1/x",
        "https://10.0.0.8/x",
        "https://169.254.169.254/latest/meta-data",
        "https://[::1]/x",
        "https://[::ffff:10.0.0.1]/x",
        "https://[64:ff9b::a9fe:a9fe]/x",
        "https://db.internal/x",
        "https:///nohost",
        "https://example.com:99999/",
    ],
)
def test_unsafe_urls_are_refused(url):
    with pytest.raises(UnsafeURL):
        check_url(url, allow_http=False, allow_private=False)


def test_public_urls_are_allowed():
    for url in ("https://example.com/hook", "https://8.8.8.8/hook"):
        check_url(url, allow_http=False, allow_private=False)


async def test_resolver_blocks_names_that_resolve_to_private_addresses():
    # 2130706433 is 127.0.0.1 in decimal; it gets past literal checks but not the resolver.
    for host in ("localhost", "2130706433"):
        with pytest.raises(OSError):
            await SafeResolver(allow_private=False).resolve(host, 443)


def test_lease_must_outlast_the_request_timeout():
    with pytest.raises(ValueError, match="LEASE"):
        Settings(
            _env_file=None,
            database_url="x",
            redis_url="x",
            api_keys="k",
            encryption_keys="k",
            request_timeout_s=30,
            lease_s=30,
        )
