"""Google OAuth 2.0 authorization-code flow (with refresh tokens)."""
from datetime import timezone

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import Flow
from googleapiclient.discovery import build

from app.config import GOOGLE_SCOPES, settings

_TOKEN_URI = "https://oauth2.googleapis.com/token"


def _client_config() -> dict:
    return {
        "web": {
            "client_id": settings.google_client_id,
            "client_secret": settings.google_client_secret,
            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
            "token_uri": _TOKEN_URI,
            "redirect_uris": [settings.google_redirect_uri],
        }
    }


def _flow(state: str | None = None) -> Flow:
    # autogenerate_code_verifier=False disables PKCE. We build a fresh Flow for the
    # auth step and again for the token exchange (the app is stateless — no session
    # store yet), so a PKCE code_verifier generated during auth wouldn't survive to
    # the callback and Google would reject the exchange with "Missing code verifier".
    # Confidential web clients authenticate with the client_secret, so PKCE is optional.
    # (M2 upgrade: persist state+verifier in Redis, then re-enable PKCE.)
    flow = Flow.from_client_config(
        _client_config(), scopes=GOOGLE_SCOPES, state=state,
        autogenerate_code_verifier=False,
    )
    flow.redirect_uri = settings.google_redirect_uri
    return flow


def auth_url() -> tuple[str, str]:
    """Return (url, state). `access_type=offline` + `prompt=consent` guarantees a
    refresh token even on repeat authorizations."""
    return _flow().authorization_url(
        access_type="offline",
        include_granted_scopes="true",
        prompt="consent",
    )


def exchange_code(code: str) -> Credentials:
    flow = _flow()
    flow.fetch_token(code=code)
    return flow.credentials


def credentials_from_tokens(
    access_token: str | None,
    refresh_token: str | None,
    expiry=None,
) -> Credentials:
    creds = Credentials(
        token=access_token,
        refresh_token=refresh_token,
        token_uri=_TOKEN_URI,
        client_id=settings.google_client_id,
        client_secret=settings.google_client_secret,
        scopes=GOOGLE_SCOPES,
    )
    if expiry is not None:
        # google-auth compares against naive UTC internally.
        creds.expiry = expiry.replace(tzinfo=None) if expiry.tzinfo else expiry
    return creds


def refresh_if_needed(creds: Credentials) -> Credentials:
    if not creds.valid and creds.refresh_token:
        creds.refresh(Request())
    return creds


def expiry_utc(creds: Credentials):
    """Return a tz-aware UTC expiry for storage in a timestamptz column."""
    if creds.expiry is None:
        return None
    return creds.expiry.replace(tzinfo=timezone.utc)


def get_user_email(creds: Credentials) -> str:
    svc = build("oauth2", "v2", credentials=creds, cache_discovery=False)
    return svc.userinfo().get().execute().get("email", "")
