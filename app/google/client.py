"""Thin wrappers over the Gmail / Calendar / Drive REST APIs.

Each fetch_* returns a list of plain dicts already normalized to our cache shape.
The write_* helpers back the Milestone-2 agent execute() paths (only invoked when a
query runs with confirm=true). All calls are synchronous (google-api-python-client),
so callers run them in a threadpool (see ingest.py / the agents).
"""
import base64
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage

from googleapiclient.discovery import build
from google.oauth2.credentials import Credentials


def _svc(name: str, version: str, creds: Credentials):
    return build(name, version, credentials=creds, cache_discovery=False)


def _parse_dt(value):
    """Google gives us several shapes: ms-epoch (Gmail internalDate),
    RFC3339 with Z or offset, or date-only. Normalize to tz-aware UTC datetime."""
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    s = str(value)
    if s.isdigit():  # Gmail internalDate, milliseconds
        return datetime.fromtimestamp(int(s) / 1000, tz=timezone.utc)
    s = s.replace("Z", "+00:00")
    try:
        if len(s) == 10:  # date-only, e.g. all-day event
            return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)
        dt = datetime.fromisoformat(s)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


# --------------------------------------------------------------------------- #
# Gmail
# --------------------------------------------------------------------------- #
def _b64(data: str) -> str:
    return base64.urlsafe_b64decode(data.encode()).decode("utf-8", errors="ignore")


def _extract_body(payload: dict) -> str:
    """Walk the MIME tree, preferring text/plain; fall back to any text/* part."""
    mime = payload.get("mimeType", "")
    body_data = payload.get("body", {}).get("data")
    if mime == "text/plain" and body_data:
        return _b64(body_data)
    text = ""
    for part in payload.get("parts", []):
        text += _extract_body(part)
    if not text and body_data and mime.startswith("text/"):
        text = _b64(body_data)
    return text


def fetch_emails(creds: Credentials, max_results: int = 50) -> list[dict]:
    svc = _svc("gmail", "v1", creds)
    listing = (
        svc.users().messages().list(userId="me", maxResults=max_results, q="-in:chats").execute()
    )
    out = []
    for ref in listing.get("messages", []):
        msg = svc.users().messages().get(userId="me", id=ref["id"], format="full").execute()
        payload = msg.get("payload", {})
        headers = {h["name"].lower(): h["value"] for h in payload.get("headers", [])}
        body = _extract_body(payload)
        out.append(
            {
                "email_id": msg["id"],
                "thread_id": msg.get("threadId"),
                "subject": headers.get("subject", ""),
                "sender": headers.get("from", ""),
                "body_preview": (body or msg.get("snippet", ""))[:500],
                "content": (body or msg.get("snippet", ""))[:8000],
                "received_at": _parse_dt(msg.get("internalDate")),
            }
        )
    return out


# --------------------------------------------------------------------------- #
# Calendar
# --------------------------------------------------------------------------- #
def fetch_events(creds: Credentials, max_results: int = 100, days_back: int = 30) -> list[dict]:
    svc = _svc("calendar", "v3", creds)
    time_min = (datetime.now(timezone.utc) - timedelta(days=days_back)).isoformat()
    listing = (
        svc.events()
        .list(
            calendarId="primary",
            timeMin=time_min,
            maxResults=max_results,
            singleEvents=True,
            orderBy="startTime",
        )
        .execute()
    )
    out = []
    for e in listing.get("items", []):
        start = e.get("start", {})
        end = e.get("end", {})
        out.append(
            {
                "event_id": e["id"],
                "title": e.get("summary", ""),
                "description": e.get("description", ""),
                "location": e.get("location", ""),
                "attendees": [a.get("email") for a in e.get("attendees", []) if a.get("email")],
                "content": " ".join(
                    filter(None, [e.get("summary"), e.get("description"), e.get("location")])
                )[:8000],
                "start_time": _parse_dt(start.get("dateTime") or start.get("date")),
                "end_time": _parse_dt(end.get("dateTime") or end.get("date")),
            }
        )
    return out


# --------------------------------------------------------------------------- #
# Drive
# --------------------------------------------------------------------------- #
def _file_content(svc, file: dict) -> str:
    """Google Docs -> export to text (easy). text/* -> download.
    Binary (PDF/docx/etc.) -> name only in Milestone 1; real extraction is a
    documented Milestone-2 upgrade (pdfminer / textract)."""
    mime = file.get("mimeType", "")
    try:
        if mime == "application/vnd.google-apps.document":
            data = svc.files().export(fileId=file["id"], mimeType="text/plain").execute()
        elif mime.startswith("text/"):
            data = svc.files().get_media(fileId=file["id"]).execute()
        else:
            return file.get("name", "")
        text = data.decode("utf-8", errors="ignore") if isinstance(data, bytes) else str(data)
        return text[:8000]
    except Exception:
        return file.get("name", "")


def fetch_files(creds: Credentials, max_results: int = 100) -> list[dict]:
    svc = _svc("drive", "v3", creds)
    listing = (
        svc.files()
        .list(
            q="trashed=false",
            pageSize=max_results,
            fields="files(id,name,mimeType,modifiedTime,webViewLink)",
        )
        .execute()
    )
    out = []
    for f in listing.get("files", []):
        content = _file_content(svc, f)
        out.append(
            {
                "file_id": f["id"],
                "name": f.get("name", ""),
                "mime_type": f.get("mimeType", ""),
                "content": content,
                "modified_at": _parse_dt(f.get("modifiedTime")),
                "web_view_link": f.get("webViewLink"),
            }
        )
    return out


# --------------------------------------------------------------------------- #
# Write helpers (Milestone 2 — used by agent execute() under confirm=true)
# Each needs a scope M1 didn't request; on a read-only token they raise 403,
# which the agents catch and turn into a "re-auth required" degraded result.
# --------------------------------------------------------------------------- #
def _raw_message(to: str, subject: str, body: str) -> str:
    msg = EmailMessage()
    msg["To"] = to
    msg["Subject"] = subject
    msg.set_content(body)
    return base64.urlsafe_b64encode(msg.as_bytes()).decode()


def create_draft(creds: Credentials, to: str, subject: str, body: str) -> dict:
    svc = _svc("gmail", "v1", creds)
    draft = (
        svc.users().drafts()
        .create(userId="me", body={"message": {"raw": _raw_message(to, subject, body)}})
        .execute()
    )
    return {"draft_id": draft.get("id")}


def send_message(creds: Credentials, to: str, subject: str, body: str) -> dict:
    svc = _svc("gmail", "v1", creds)
    sent = svc.users().messages().send(
        userId="me", body={"raw": _raw_message(to, subject, body)}
    ).execute()
    return {"message_id": sent.get("id")}


def create_event(creds: Credentials, summary: str, start_iso: str, end_iso: str,
                 attendees: list[str] | None = None, description: str = "") -> dict:
    svc = _svc("calendar", "v3", creds)
    body = {
        "summary": summary,
        "description": description,
        "start": {"dateTime": start_iso},
        "end": {"dateTime": end_iso},
        "attendees": [{"email": a} for a in (attendees or [])],
    }
    ev = svc.events().insert(calendarId="primary", body=body).execute()
    return {"event_id": ev.get("id"), "html_link": ev.get("htmlLink")}


def update_event(creds: Credentials, event_id: str, updates: dict) -> dict:
    svc = _svc("calendar", "v3", creds)
    ev = svc.events().patch(calendarId="primary", eventId=event_id, body=updates).execute()
    return {"event_id": ev.get("id"), "html_link": ev.get("htmlLink")}


def delete_event(creds: Credentials, event_id: str) -> dict:
    svc = _svc("calendar", "v3", creds)
    svc.events().delete(calendarId="primary", eventId=event_id).execute()
    return {"deleted": event_id}


def share_file(creds: Credentials, file_id: str, email: str, role: str = "reader") -> dict:
    svc = _svc("drive", "v3", creds)
    perm = svc.permissions().create(
        fileId=file_id,
        body={"type": "user", "role": role, "emailAddress": email},
        sendNotificationEmail=True,
    ).execute()
    return {"permission_id": perm.get("id"), "file_id": file_id, "shared_with": email}
