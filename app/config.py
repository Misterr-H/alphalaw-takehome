import os

# Must be set BEFORE google-auth-oauthlib is imported anywhere.
#   INSECURE_TRANSPORT: allow the http://localhost callback in local dev (never in prod).
#   RELAX_TOKEN_SCOPE:  Google silently adds the `openid` scope, which otherwise
#                       makes oauthlib raise "Scope has changed".
os.environ.setdefault("OAUTHLIB_INSECURE_TRANSPORT", "1")
os.environ.setdefault("OAUTHLIB_RELAX_TOKEN_SCOPE", "1")

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/orchestrator"
    redis_url: str = "redis://localhost:6379/0"

    openai_api_key: str = ""
    embedding_model: str = "text-embedding-3-small"

    # --- Sync caps (keep embedding cost/quota bounded on data-heavy accounts) ---
    # Each item costs one embedding of up to `embed_char_limit` chars. With these
    # defaults a full sync embeds ≲100 items × ~500 tokens ≈ 50k tokens (fractions
    # of a cent on text-embedding-3-small). Raise them once you've confirmed cost.
    sync_max_emails: int = 25
    sync_max_events: int = 50
    sync_calendar_days_back: int = 30
    sync_max_files: int = 25
    embed_char_limit: int = 2000

    # Reasoning layer (intent / planning / synthesis). Groq serves gpt-oss-120b over an
    # OpenAI-compatible API — fast enough to help hit the latency targets. Embeddings stay
    # on OpenAI. gpt-oss-120b's json_schema strict mode is unreliable on Groq, so llm.py
    # uses json_object mode + Pydantic validation + retry instead.
    groq_api_key: str = ""
    llm_model: str = "openai/gpt-oss-120b"

    # Used to resolve relative dates ("next Tuesday", "tomorrow") in the intent classifier.
    default_timezone: str = "America/New_York"

    google_client_id: str = ""
    google_client_secret: str = ""
    google_redirect_uri: str = "http://localhost:8010/auth/google/callback"

    fernet_key: str = ""


settings = Settings()

# Read scopes for all three services, plus email/openid to identify the account, plus
# the Milestone-2 WRITE scopes (draft/send mail, create/update/delete events, share files).
#
# NOTE: accounts connected under Milestone 1 hold read-only tokens. To exercise the write
# ops you must RE-AUTH (hit /auth/google again) so Google grants the new scopes. Until then
# the agents degrade safely: a write op returns a *proposed action* (e.g. a drafted email)
# instead of a 403. See app/agents/.
GOOGLE_SCOPES = [
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/gmail.compose",   # create drafts
    "https://www.googleapis.com/auth/gmail.send",       # send mail
    "https://www.googleapis.com/auth/calendar",         # read/write events
    # Full drive scope, deliberately: drive.file only covers files THIS APP created or
    # the user opened via its picker — permissions.create on any pre-existing file 403s
    # with appNotAuthorizedToFile. Sharing arbitrary indexed files needs full drive
    # (which also subsumes drive.readonly for ingestion). Restricted scope: fine for a
    # Testing-mode app with test users; production would need Google verification.
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/userinfo.email",
    "openid",
]
