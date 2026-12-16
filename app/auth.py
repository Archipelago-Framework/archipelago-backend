import hashlib
import logging
import secrets
from typing import Annotated

from fastapi import Depends, HTTPException, Request
from pwdlib import PasswordHash

from app import logs
from app.db import auth as auth_db
from app.models.auth import Session

ACCESS_COOKIE = "archipelago_access"
REFRESH_COOKIE = "archipelago_refresh"
REFRESH_COOKIE_PATH = "/auth"  # Only the auth routes need it

passwords = PasswordHash.recommended()
logger = logging.getLogger(__name__)


def mint_token() -> str:
    return secrets.token_urlsafe(32)


def hash_token(token: str) -> bytes:
    return hashlib.sha256(token.encode()).digest()


def require_origin(request: Request) -> None:
    origin = request.headers.get("origin")
    if origin != request.app.state.settings.cors_origin:
        logger.warning("request refused", extra={"reason": "untrusted origin", "origin": origin})
        raise HTTPException(403, "We couldn't verify where this request came from, so it was blocked.")


async def require_session(request: Request) -> Session:
    token = request.cookies.get(ACCESS_COOKIE)
    session = await auth_db.get_session(request.app.state.pool, hash_token(token)) if token else None
    if session is None:
        raise HTTPException(401, "You're not logged in, or your session has expired. Log in to continue.")
    logs.user_id.set(str(session.user_id))
    return session


CurrentSession = Annotated[Session, Depends(require_session)]


async def require_csrf(request: Request, session: CurrentSession) -> Session:
    require_origin(request)
    if not secrets.compare_digest(request.headers.get("x-csrf-token", "").encode(), session.csrf_token.encode()):
        logger.warning("request refused", extra={"reason": "csrf token mismatch"})
        raise HTTPException(403, "Your session is out of date. Reload the page and try again.")
    return session


CsrfSession = Annotated[Session, Depends(require_csrf)]
