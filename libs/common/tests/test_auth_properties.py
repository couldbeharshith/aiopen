import string

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hypothesis import assume, given
from hypothesis import strategies as st
from jwt.utils import base64url_decode

from common.auth import (
    ACCESS_TOKEN_AUDIENCE,
    ACCESS_TOKEN_ISSUER,
    ALGORITHM,
    SERVICE_NAMES,
    AccessClaims,
    AccessTokenVerifier,
    ServiceClaims,
    ServiceTokenSigner,
    ServiceTokenVerifier,
    TokenError,
    issue_access_token,
    verify_access_token,
)

pytestmark = pytest.mark.property

IDENTITY_KEY = Ed25519PrivateKey.generate()
IDENTITY_PUBLIC_KEY = IDENTITY_KEY.public_key()
FOREIGN_KEY = Ed25519PrivateKey.generate()
SERVICE_KEYS = {name: Ed25519PrivateKey.generate() for name in sorted(SERVICE_NAMES)}
TRUSTED_SERVICE_KEYS = {name: key.public_key() for name, key in SERVICE_KEYS.items()}
SERVICE_TTL_S = 300
SERVICE_REUSE_S = 240
SERVICE_LEEWAY_S = 30

subjects = st.text(min_size=1, max_size=64)
names = st.text(max_size=64)
ttls = st.integers(min_value=1, max_value=10 * 86400)
instants = st.integers(min_value=1_000_000_000, max_value=4_000_000_000)
leeways = st.integers(min_value=0, max_value=120)
services = st.sampled_from(sorted(SERVICE_NAMES))
replacement_chars = st.sampled_from(string.ascii_letters + string.digits + "-_.=+/!~")


def _signed_parts(token: str) -> tuple[bytes, bytes] | None:
    """What PyJWT verifies: the raw signing input and the decoded signature."""
    try:
        signing_input, signature = token.encode().rsplit(b".", 1)
        return signing_input, base64url_decode(signature)
    except ValueError:
        return None


@given(sub=subjects, name=names, ttl_s=ttls, issued_at=instants, leeway_s=leeways, data=st.data())
def test_property_11_access_token_round_trip(
    sub: str, name: str, ttl_s: int, issued_at: int, leeway_s: int, data: st.DataObject
) -> None:
    token = issue_access_token(IDENTITY_KEY, sub, name, ttl_s, now=issued_at)
    checked_at = issued_at + data.draw(st.integers(-leeway_s, ttl_s + leeway_s - 1))
    expected = AccessClaims(sub=sub, name=name, iat=issued_at, exp=issued_at + ttl_s)

    claims = verify_access_token(token, IDENTITY_PUBLIC_KEY, leeway_s=leeway_s, now=checked_at)
    verifier = AccessTokenVerifier(IDENTITY_PUBLIC_KEY, leeway_s=leeway_s, clock=lambda: checked_at)

    assert claims == expected
    assert verifier.verify(token) == expected
    assert verifier.verify(token) == expected


@given(sub=subjects, name=names, ttl_s=ttls, issued_at=instants, data=st.data())
def test_property_11_modified_access_token_rejected(
    sub: str, name: str, ttl_s: int, issued_at: int, data: st.DataObject
) -> None:
    token = issue_access_token(IDENTITY_KEY, sub, name, ttl_s, now=issued_at)
    index = data.draw(st.integers(0, len(token) - 1))
    replacement = data.draw(replacement_chars.filter(lambda char: char != token[index]))
    modified = token[:index] + replacement + token[index + 1 :]
    assume(_signed_parts(modified) != _signed_parts(token))
    verifier = AccessTokenVerifier(IDENTITY_PUBLIC_KEY, clock=lambda: issued_at)
    verifier.verify(token)

    with pytest.raises(TokenError):
        verify_access_token(modified, IDENTITY_PUBLIC_KEY, now=issued_at)
    with pytest.raises(TokenError):
        verifier.verify(modified)


@given(
    sub=subjects,
    name=names,
    ttl_s=ttls,
    issued_at=instants,
    leeway_s=leeways,
    late_by=st.integers(min_value=0, max_value=10**6),
)
def test_property_11_expired_access_token_rejected(
    sub: str, name: str, ttl_s: int, issued_at: int, leeway_s: int, late_by: int
) -> None:
    token = issue_access_token(IDENTITY_KEY, sub, name, ttl_s, now=issued_at)
    checked_at = issued_at + ttl_s + leeway_s + late_by
    clock = [float(issued_at)]
    verifier = AccessTokenVerifier(IDENTITY_PUBLIC_KEY, leeway_s=leeway_s, clock=lambda: clock[0])
    verifier.verify(token)
    clock[0] = checked_at

    with pytest.raises(TokenError):
        verify_access_token(token, IDENTITY_PUBLIC_KEY, leeway_s=leeway_s, now=checked_at)
    with pytest.raises(TokenError):
        verifier.verify(token)
    assert len(verifier) == 0


@given(
    sub=subjects,
    name=names,
    ttl_s=ttls,
    issued_at=instants,
    audience=st.text(min_size=1, max_size=32).filter(lambda aud: aud != ACCESS_TOKEN_AUDIENCE),
)
def test_property_11_access_token_for_other_audience_or_key_rejected(
    sub: str, name: str, ttl_s: int, issued_at: int, audience: str
) -> None:
    other_audience = jwt.encode(
        {
            "iss": ACCESS_TOKEN_ISSUER,
            "aud": audience,
            "sub": sub,
            "name": name,
            "iat": issued_at,
            "exp": issued_at + ttl_s,
        },
        IDENTITY_KEY,
        algorithm=ALGORITHM,
        headers={"kid": ACCESS_TOKEN_ISSUER},
    )
    foreign_signer = issue_access_token(FOREIGN_KEY, sub, name, ttl_s, now=issued_at)

    with pytest.raises(TokenError):
        verify_access_token(other_audience, IDENTITY_PUBLIC_KEY, now=issued_at)
    with pytest.raises(TokenError):
        verify_access_token(foreign_signer, IDENTITY_PUBLIC_KEY, now=issued_at)


@given(caller=services, audience=services, issued_at=instants, data=st.data())
def test_property_11_service_token_round_trip_and_audience(
    caller: str, audience: str, issued_at: int, data: st.DataObject
) -> None:
    signer = ServiceTokenSigner(
        caller,
        SERVICE_KEYS[caller],
        ttl_s=SERVICE_TTL_S,
        reuse_s=SERVICE_REUSE_S,
        clock=lambda: issued_at,
    )
    token = signer.token_for(audience)
    other_audience = data.draw(services.filter(lambda name: name != audience))
    expired_at = issued_at + SERVICE_TTL_S + SERVICE_LEEWAY_S

    def verifier(service: str, at: int) -> ServiceTokenVerifier:
        return ServiceTokenVerifier(
            service, TRUSTED_SERVICE_KEYS, leeway_s=SERVICE_LEEWAY_S, clock=lambda: at
        )

    now = issued_at
    cached = ServiceTokenVerifier(
        audience, TRUSTED_SERVICE_KEYS, leeway_s=SERVICE_LEEWAY_S, clock=lambda: now
    )
    claims = cached.verify(token, frozenset({caller}))
    assert cached.verify(token, frozenset({caller})) == claims
    with pytest.raises(TokenError):
        cached.verify(token, SERVICE_NAMES - {caller})
    now = expired_at
    with pytest.raises(TokenError):
        cached.verify(token, frozenset({caller}))

    assert claims == ServiceClaims(
        iss=caller, aud=audience, iat=issued_at, exp=issued_at + SERVICE_TTL_S
    )
    with pytest.raises(TokenError):
        verifier(other_audience, issued_at).verify(token, frozenset({caller}))
    with pytest.raises(TokenError):
        verifier(audience, issued_at).verify(token, SERVICE_NAMES - {caller})
    with pytest.raises(TokenError):
        verifier(audience, expired_at).verify(token, frozenset({caller}))
