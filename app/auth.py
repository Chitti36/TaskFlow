"""
JWT authentication with role-based tiers.

Tiers
-----
free    — 5 jobs/minute, max 10 concurrent jobs
pro     — 60 jobs/minute, max 100 concurrent jobs
admin   — unlimited, can access all users' jobs

Token TTL: 24 hours.
In production, store users in the DB with hashed passwords.
"""

import os
from datetime import datetime, timedelta
from typing import Optional

from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel

SECRET_KEY     = os.getenv("SECRET_KEY", "taskflow-dev-secret-change-in-prod")
ALGORITHM      = "HS256"
TOKEN_TTL_HOURS = 24

# ─── Demo user registry ───────────────────────────────────────────────────────
# Passwords: free_user→"free123", pro_user→"pro123", admin→"admin123"
USERS_DB = {
    "free_user": {
        "hashed_password": "$2b$12$KIX/zDfWI3qvM0xE6K6xLuJ.UqHc.7XAqX.EQgDtRSJE5WlxN5Qtu",
        "tier": "free",
    },
    "pro_user": {
        "hashed_password": "$2b$12$1VW1B7P5C1n9V2.JYqAzMO8MtB4vMLYOT/7T1c.l1P5eeAtVuqrSe",
        "tier": "pro",
    },
    "admin": {
        "hashed_password": "$2b$12$KIX/zDfWI3qvM0xE6K6xLuJ.UqHc.7XAqX.EQgDtRSJE5WlxN5Qtu",
        "tier": "admin",
    },
}

RATE_LIMITS = {
    "free":  {"jobs_per_minute": 5,  "max_concurrent": 10},
    "pro":   {"jobs_per_minute": 60, "max_concurrent": 100},
    "admin": {"jobs_per_minute": 999, "max_concurrent": 999},
}

pwd_context   = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")


class TokenResponse(BaseModel):
    access_token: str
    token_type:   str
    tier:         str
    expires_in:   int


class CurrentUser(BaseModel):
    username: str
    tier:     str


def create_access_token(username: str, tier: str) -> str:
    expire = datetime.utcnow() + timedelta(hours=TOKEN_TTL_HOURS)
    return jwt.encode(
        {"sub": username, "tier": tier, "exp": expire},
        SECRET_KEY,
        algorithm=ALGORITHM,
    )


def get_current_user(token: str = Depends(oauth2_scheme)) -> CurrentUser:
    exc = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired token",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload  = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username = payload.get("sub")
        tier     = payload.get("tier")
        if not username or not tier:
            raise exc
    except JWTError:
        raise exc

    if username not in USERS_DB:
        raise exc

    return CurrentUser(username=username, tier=tier)


def login(form_data: OAuth2PasswordRequestForm) -> TokenResponse:
    user = USERS_DB.get(form_data.username)
    if not user or not pwd_context.verify(form_data.password, user["hashed_password"]):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
        )
    token = create_access_token(form_data.username, user["tier"])
    return TokenResponse(
        access_token=token,
        token_type="bearer",
        tier=user["tier"],
        expires_in=TOKEN_TTL_HOURS * 3600,
    )
