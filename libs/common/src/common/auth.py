import base64
import binascii
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, Self

import jwt
import orjson
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from fastapi import Depends, FastAPI, Request
from pydantic import Field, model_validator

from common.problems import ProblemError
from common.settings import ServiceSettings

ALGORITHM = "EdDSA"
ACCESS_TOKEN_ISSUER = "blinkut-identity"
ACCESS_TOKEN_AUDIENCE = "blinkut-api"
SERVICE_NAMES = frozenset(
    {"inventory", "checkout", "catalog", "payment-mock", "notifier", "ops-copilot"}
)
JWKS_FILE = "jwks.json"
IDENTITY_KEY_FILE = "identity.pem"
MAX_TOKEN_LENGTH = 4096
DEFAULT_CLAIMS_CACHE_SIZE = 50_000

_ACCESS_REQUIRED_CLAIMS = ["iss", "aud", "sub", "name", "iat", "exp"]
_SERVICE_REQUIRED_CLAIMS = ["iss", "aud", "iat", "exp"]

Clock = Callable[[], float]


class AuthSettings(ServiceSettings):
    """Settings mixin for services that issue, sign or verify tokens."""

    secrets_dir: Path = Path("secrets")
    access_token_ttl_s: int = Field(default=86400, gt=0)
    jwt_leeway_s: int = Field(default=30, ge=0)
    service_token_ttl_s: int = Field(default=300, gt=0)
    service_token_reuse_s: int = Field(default=240, gt=0)

    @model_validator(mode="after")
    def _reuse_shorter_than_ttl(self) -> Self:
        if self.service_token_reuse_s >= self.service_token_ttl_s:
            raise ValueError("SERVICE_TOKEN_REUSE_S must be shorter than SERVICE_TOKEN_TTL_S")
        return self


class TokenError(Exception):
    """A token failed verification. The message is safe to return to the caller."""


@dataclass(frozen=True, slots=True)
class AccessClaims:
    sub: str
    name: str
    iat: int
    exp: int


@dataclass(frozen=True, slots=True)
class ServiceClaims:
    iss: str
    aud: str
    iat: int
    exp: int


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _require_service_name(name: str) -> str:
    if name not in SERVICE_NAMES:
        raise ValueError(f"unknown service {name!r}; expected one of {sorted(SERVICE_NAMES)}")
    return name


def _decode(
    token: str,
    key: Ed25519PublicKey,
    *,
    audience: str,
    issuer: str,
    required: list[str],
    leeway_s: float,
    now: float,
) -> dict[str, Any]:
    if len(token) > MAX_TOKEN_LENGTH:
        raise TokenError("Token is too long.")
    try:
        payload = jwt.decode(
            token,
            key,
            algorithms=[ALGORITHM],
            audience=audience,
            issuer=issuer,
            options={
                "require": required,
                "verify_exp": False,
                "verify_iat": False,
                "verify_nbf": False,
            },
        )
    except jwt.InvalidAudienceError:
        raise TokenError("Token is for another audience.") from None
    except jwt.InvalidIssuerError:
        raise TokenError("Token has an unexpected issuer.") from None
    except jwt.InvalidSignatureError:
        raise TokenError("Token signature is invalid.") from None
    except jwt.InvalidTokenError:
        raise TokenError("Token is malformed or invalid.") from None

    exp, iat = payload["exp"], payload["iat"]
    if not _is_int(exp) or not _is_int(iat):
        raise TokenError("Token times are invalid.")
    if now >= exp + leeway_s:
        raise TokenError("Token has expired.")
    if iat > now + leeway_s:
        raise TokenError("Token was issued in the future.")
    return payload


def issue_access_token(
    private_key: Ed25519PrivateKey,
    sub: str,
    name: str,
    ttl_s: int,
    *,
    now: float | None = None,
) -> str:
    """Sign an Access_Token. Only the identity key holder (inventory-api) calls this."""
    if not sub:
        raise ValueError("sub must not be empty")
    if ttl_s <= 0:
        raise ValueError("ttl_s must be positive")
    iat = int(time.time() if now is None else now)
    payload = {
        "iss": ACCESS_TOKEN_ISSUER,
        "aud": ACCESS_TOKEN_AUDIENCE,
        "sub": sub,
        "name": name,
        "iat": iat,
        "exp": iat + ttl_s,
    }
    return jwt.encode(
        payload, private_key, algorithm=ALGORITHM, headers={"kid": ACCESS_TOKEN_ISSUER}
    )


def verify_access_token(
    token: str,
    public_key: Ed25519PublicKey,
    *,
    leeway_s: float = 30,
    now: float | None = None,
) -> AccessClaims:
    """Verify signature, issuer, audience and lifetime of an Access_Token, without caching."""
    payload = _decode(
        token,
        public_key,
        audience=ACCESS_TOKEN_AUDIENCE,
        issuer=ACCESS_TOKEN_ISSUER,
        required=_ACCESS_REQUIRED_CLAIMS,
        leeway_s=leeway_s,
        now=time.time() if now is None else now,
    )
    sub, name = payload["sub"], payload["name"]
    if not isinstance(sub, str) or not sub or not isinstance(name, str):
        raise TokenError("Token subject or name is invalid.")
    return AccessClaims(sub=sub, name=name, iat=payload["iat"], exp=payload["exp"])


class AccessTokenVerifier:
    """Verifies Access_Tokens and caches verified claims in a bounded LRU until they expire."""

    def __init__(
        self,
        public_key: Ed25519PublicKey,
        *,
        leeway_s: float = 30,
        cache_size: int = DEFAULT_CLAIMS_CACHE_SIZE,
        clock: Clock = time.time,
    ) -> None:
        if cache_size <= 0:
            raise ValueError("cache_size must be positive")
        self._public_key = public_key
        self._leeway_s = leeway_s
        self._cache_size = cache_size
        self._clock = clock
        self._cache: OrderedDict[str, AccessClaims] = OrderedDict()

    def verify(self, token: str) -> AccessClaims:
        now = self._clock()
        cached = self._cache.get(token)
        if cached is not None:
            if now < cached.exp + self._leeway_s:
                self._cache.move_to_end(token)
                return cached
            del self._cache[token]
            raise TokenError("Token has expired.")
        claims = verify_access_token(token, self._public_key, leeway_s=self._leeway_s, now=now)
        self._cache[token] = claims
        if len(self._cache) > self._cache_size:
            self._cache.popitem(last=False)
        return claims

    def __len__(self) -> int:
        return len(self._cache)


class ServiceTokenSigner:
    """Mints Service_Tokens for one calling service and reuses each one per audience."""

    def __init__(
        self,
        service_name: str,
        private_key: Ed25519PrivateKey,
        *,
        ttl_s: int = 300,
        reuse_s: float = 240,
        clock: Clock = time.time,
    ) -> None:
        if not 0 < reuse_s < ttl_s:
            raise ValueError("reuse_s must be positive and shorter than ttl_s")
        self.service_name = _require_service_name(service_name)
        self._private_key = private_key
        self._ttl_s = ttl_s
        self._reuse_s = reuse_s
        self._clock = clock
        self._cache: dict[str, tuple[str, float]] = {}

    def token_for(self, audience: str) -> str:
        now = self._clock()
        cached = self._cache.get(audience)
        if cached is not None and now - cached[1] < self._reuse_s:
            return cached[0]
        _require_service_name(audience)
        iat = int(now)
        payload = {"iss": self.service_name, "aud": audience, "iat": iat, "exp": iat + self._ttl_s}
        token = jwt.encode(
            payload, self._private_key, algorithm=ALGORITHM, headers={"kid": self.service_name}
        )
        self._cache[audience] = (token, now)
        return token

    def authorization_header(self, audience: str) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token_for(audience)}"}


class ServiceTokenVerifier:
    """Verifies Service_Tokens addressed to one service against the callers' public keys."""

    def __init__(
        self,
        service_name: str,
        trusted_keys: Mapping[str, Ed25519PublicKey],
        *,
        leeway_s: float = 30,
        clock: Clock = time.time,
    ) -> None:
        self.service_name = _require_service_name(service_name)
        self._keys = {name: key for name, key in trusted_keys.items() if name in SERVICE_NAMES}
        self._leeway_s = leeway_s
        self._clock = clock

        self._verified: OrderedDict[str, ServiceClaims] = OrderedDict()

    def verify(self, token: str, allowed_callers: frozenset[str]) -> ServiceClaims:
        now = self._clock()
        cached = self._verified.get(token)
        if (
            cached
            and cached.iss in allowed_callers
            and (cached.iat - self._leeway_s <= now < cached.exp + self._leeway_s)
        ):
            return cached
        if len(token) > MAX_TOKEN_LENGTH:
            raise TokenError("Token is too long.")
        try:
            caller = jwt.get_unverified_header(token).get("kid")
        except jwt.InvalidTokenError:
            raise TokenError("Token is malformed or invalid.") from None
        if not isinstance(caller, str) or caller not in allowed_callers:
            raise TokenError("Caller is not allowed to call this endpoint.")
        key = self._keys.get(caller)
        if key is None:
            raise TokenError("Caller has no trusted key.")
        payload = _decode(
            token,
            key,
            audience=self.service_name,
            issuer=caller,
            required=_SERVICE_REQUIRED_CLAIMS,
            leeway_s=self._leeway_s,
            now=now,
        )
        claims = ServiceClaims(
            iss=caller, aud=self.service_name, iat=payload["iat"], exp=payload["exp"]
        )
        self._verified[token] = claims
        if len(self._verified) > 64:
            self._verified.popitem(last=False)
        return claims


def _b64url_decode(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def load_jwks(path: Path) -> dict[str, Ed25519PublicKey]:
    """Read Ed25519 public keys by kid from a JWKS file; other key types are skipped."""
    document = orjson.loads(path.read_bytes())
    keys: dict[str, Ed25519PublicKey] = {}
    for jwk in document.get("keys", []):
        if jwk.get("kty") != "OKP" or jwk.get("crv") != "Ed25519":
            continue
        if jwk.get("alg", ALGORITHM) != ALGORITHM:
            continue
        kid, x = jwk.get("kid"), jwk.get("x")
        if not isinstance(kid, str) or not isinstance(x, str):
            raise ValueError(f"{path}: Ed25519 key without string kid and x")
        try:
            keys[kid] = Ed25519PublicKey.from_public_bytes(_b64url_decode(x))
        except (binascii.Error, ValueError) as exc:
            raise ValueError(f"{path}: invalid Ed25519 key {kid!r}") from exc
    return keys


def load_private_key(path: Path) -> Ed25519PrivateKey:
    key = serialization.load_pem_private_key(path.read_bytes(), password=None)
    if not isinstance(key, Ed25519PrivateKey):
        raise ValueError(f"{path} is not an Ed25519 private key")
    return key


def service_key_file(service_name: str) -> str:
    return f"service-{_require_service_name(service_name)}.pem"


def load_identity_key(settings: AuthSettings) -> Ed25519PrivateKey:
    return load_private_key(settings.secrets_dir / IDENTITY_KEY_FILE)


def load_access_token_verifier(settings: AuthSettings) -> AccessTokenVerifier:
    keys = load_jwks(settings.secrets_dir / JWKS_FILE)
    public_key = keys.get(ACCESS_TOKEN_ISSUER)
    if public_key is None:
        raise ValueError(f"{JWKS_FILE} has no key with kid {ACCESS_TOKEN_ISSUER!r}")
    return AccessTokenVerifier(public_key, leeway_s=settings.jwt_leeway_s)


def load_service_token_verifier(settings: AuthSettings, service_name: str) -> ServiceTokenVerifier:
    keys = load_jwks(settings.secrets_dir / JWKS_FILE)
    return ServiceTokenVerifier(service_name, keys, leeway_s=settings.jwt_leeway_s)


def load_service_token_signer(settings: AuthSettings, service_name: str) -> ServiceTokenSigner:
    private_key = load_private_key(settings.secrets_dir / service_key_file(service_name))
    return ServiceTokenSigner(
        service_name,
        private_key,
        ttl_s=settings.service_token_ttl_s,
        reuse_s=settings.service_token_reuse_s,
    )


def install_auth(
    app: FastAPI,
    *,
    access_verifier: AccessTokenVerifier | None = None,
    service_verifier: ServiceTokenVerifier | None = None,
) -> None:
    """Make verifiers available to require_user and require_service on this app."""
    if access_verifier is not None:
        app.state.access_token_verifier = access_verifier
    if service_verifier is not None:
        app.state.service_token_verifier = service_verifier


def bearer_token(request: Request) -> str | None:
    header = request.headers.get("authorization")
    if header is None:
        return None
    scheme, _, token = header.partition(" ")
    token = token.strip()
    if scheme.lower() != "bearer" or not token:
        return None
    return token


def _unauthenticated(detail: str, *, invalid_token: bool) -> ProblemError:
    challenge = 'Bearer error="invalid_token"' if invalid_token else "Bearer"
    return ProblemError(401, "UNAUTHENTICATED", detail, headers={"WWW-Authenticate": challenge})


def _app_state_verifier[T](request: Request, name: str, kind: type[T]) -> T:
    verifier = getattr(request.app.state, name, None)
    if not isinstance(verifier, kind):
        raise RuntimeError(f"install_auth() did not register a {kind.__name__}")
    return verifier


async def require_user(request: Request) -> AccessClaims:
    """FastAPI dependency: the verified Access_Token claims, or 401 UNAUTHENTICATED."""
    token = bearer_token(request)
    if token is None:
        raise _unauthenticated("Missing bearer access token.", invalid_token=False)
    verifier = _app_state_verifier(request, "access_token_verifier", AccessTokenVerifier)
    try:
        return verifier.verify(token)
    except TokenError as exc:
        raise _unauthenticated(str(exc), invalid_token=True) from None


def require_service(*allowed_callers: str) -> Callable[[Request], Awaitable[ServiceClaims]]:
    """FastAPI dependency factory: a verified Service_Token from one of the allowed callers."""
    if not allowed_callers:
        raise ValueError("require_service needs at least one allowed caller")
    callers = frozenset(_require_service_name(name) for name in allowed_callers)

    async def dependency(request: Request) -> ServiceClaims:
        token = bearer_token(request)
        if token is None:
            raise _unauthenticated("Missing bearer service token.", invalid_token=False)
        verifier = _app_state_verifier(request, "service_token_verifier", ServiceTokenVerifier)
        try:
            return verifier.verify(token, callers)
        except TokenError as exc:
            raise _unauthenticated(str(exc), invalid_token=True) from None

    return dependency


CurrentUser = Annotated[AccessClaims, Depends(require_user)]
