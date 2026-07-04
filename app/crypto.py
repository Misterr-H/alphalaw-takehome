"""Symmetric encryption for OAuth tokens at rest.

This is the fix for the exact issue we flagged: storing Google access/refresh
tokens in plaintext means a DB leak hands an attacker every user's Google account.
Tokens are Fernet-encrypted (AES-128-CBC + HMAC) before they ever touch the DB.

In production you'd upgrade FERNET_KEY to an envelope-encryption scheme backed by
a KMS (AWS KMS / GCP KMS) with rotation — noted in DESIGN.md.
"""
from cryptography.fernet import Fernet

from app.config import settings

if not settings.fernet_key:
    raise RuntimeError(
        "FERNET_KEY is not set. Generate one with:\n"
        '  python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"'
    )

_fernet = Fernet(settings.fernet_key.encode())


def encrypt(plaintext: str | None) -> str | None:
    if plaintext is None:
        return None
    return _fernet.encrypt(plaintext.encode()).decode()


def decrypt(ciphertext: str | None) -> str | None:
    if ciphertext is None:
        return None
    return _fernet.decrypt(ciphertext.encode()).decode()
