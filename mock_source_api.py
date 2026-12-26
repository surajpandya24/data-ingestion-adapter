"""
Mock source API for the CDPG data engineering take-home assignment.

Simulates a state department API that serves air-quality sensor readings:
- token-based auth, tokens expire after 30 seconds
- pagination, at most 10,000 records per page
- slow responses, random 500/503 errors and 429 rate limiting
- duplicate and invalid records in the data

Run:
    pip install fastapi uvicorn
    uvicorn mock_source_api:app --host 0.0.0.0 --port 8000

Settings (environment variables, all optional):
    TOKEN_TTL_SECONDS   default 30
    MIN_DELAY_SECONDS   default 2.0   (delay per /v1/readings call)
    MAX_DELAY_SECONDS   default 4.0
    FAILURE_RATE        default 0.10  (share of calls returning 500/503)
    RATE_LIMIT_RATE     default 0.05  (share of calls returning 429)
    LIVE_MODE           default true  (add new readings while running)
    LIVE_INTERVAL_SECONDS default 60  (how often new readings are added)

Data: 100,000 historical readings (1-6 Nov 2026) are built at start-up, the same on every
start. In live mode, a new round of readings for all ~200 devices, timestamped with the
current time, is added every LIVE_INTERVAL_SECONDS, so incremental runs find new data.

Do not change this file for your solution. Your adapter must work against it as provided.
"""

import os
import random
import secrets
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel

CLIENT_ID = "candidate"
CLIENT_SECRET = "cdpg-2026"

TOKEN_TTL = int(os.getenv("TOKEN_TTL_SECONDS", "30"))
MIN_DELAY = float(os.getenv("MIN_DELAY_SECONDS", "2.0"))
MAX_DELAY = float(os.getenv("MAX_DELAY_SECONDS", "4.0"))
FAILURE_RATE = float(os.getenv("FAILURE_RATE", "0.10"))
RATE_LIMIT_RATE = float(os.getenv("RATE_LIMIT_RATE", "0.05"))
LIVE_MODE = os.getenv("LIVE_MODE", "true").lower() in ("1", "true", "yes")
LIVE_INTERVAL = float(os.getenv("LIVE_INTERVAL_SECONDS", "60"))

MAX_PAGE_SIZE = 10_000
TOTAL_RECORDS = 100_000

CITIES = {
    "Jaipur": ["Malviya Nagar", "Vaishali Nagar", "Mansarovar", "C-Scheme", "Sanganer"],
    "Jodhpur": ["Sardarpura", "Ratanada", "Paota"],
    "Udaipur": ["Hiran Magri", "Sector 14", "Fatehpura"],
    "Kota": ["Talwandi", "Vigyan Nagar"],
}


def _make_devices() -> list:
    rng = random.Random(42)
    devices = []
    for i in range(1, 201):
        city = rng.choice(list(CITIES))
        devices.append({"device_id": f"AQ-{i:04d}", "city": city, "ward": rng.choice(CITIES[city])})
    return devices


DEVICES = _make_devices()


def _readings_for(observed: datetime, rng: random.Random) -> list:
    """One round of readings (one per device) at a given time, with gaps, bad rows and duplicates."""
    out = []
    for dev in DEVICES:
        # some devices go silent for a while (gaps in data)
        if rng.random() < 0.03:
            continue
        pm25 = round(max(0.0, rng.gauss(85, 40)), 1)
        rec = {
            "device_id": dev["device_id"],
            "city": dev["city"],
            "ward": dev["ward"],
            "observed_at": observed.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "pm25": pm25,
            "pm10": round(pm25 * rng.uniform(1.3, 2.0), 1),
            "no2": round(max(0.0, rng.gauss(30, 12)), 1),
            "temperature_c": round(rng.gauss(22, 6), 1),
        }
        roll = rng.random()
        if roll < 0.004:
            rec["pm25"] = -1 * rng.randint(1, 50)          # negative value
        elif roll < 0.007:
            rec["pm25"] = None                              # missing value
        elif roll < 0.009:
            rec["pm25"] = rng.randint(1500, 9999)           # out of range
        elif roll < 0.011:
            rec["observed_at"] = observed.strftime("%d/%m/%Y %H:%M")  # wrong date format
        elif roll < 0.012:
            rec["device_id"] = ""                           # missing device id
        elif roll < 0.013:
            rec["pm25"] = str(rec["pm25"])                  # number sent as text
        out.append(rec)
        # about 2% of readings are sent again (same device and time)
        if rng.random() < 0.02:
            dup = dict(rec)
            if rng.random() < 0.5 and isinstance(dup.get("pm25"), (int, float)):
                dup["pm25"] = round(dup["pm25"] + rng.uniform(-2, 2), 1)  # resend with a corrected value
            out.append(dup)
    return out


def _build_dataset() -> list:
    """Deterministic history: 100,000 readings at 15-minute intervals from 1 Nov 2026."""
    rng = random.Random(42)
    start = datetime(2026, 11, 1, tzinfo=timezone.utc)
    records = []
    step = 0
    while len(records) < TOTAL_RECORDS:
        records.extend(_readings_for(start + timedelta(minutes=15 * step), rng))
        step += 1
    return records[:TOTAL_RECORDS]


DATA = _build_dataset()
DATA_LOCK = threading.Lock()
TOKENS: dict = {}


def _live_feed():
    """Live mode: every LIVE_INTERVAL_SECONDS, add a new round of readings timestamped now."""
    rng = random.Random()
    while True:
        time.sleep(LIVE_INTERVAL)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        new = _readings_for(now, rng)
        with DATA_LOCK:
            DATA.extend(new)


app = FastAPI(title="Mock Department Air Quality API", version="1.1")


@app.on_event("startup")
def _start_live_feed():
    if LIVE_MODE:
        threading.Thread(target=_live_feed, daemon=True).start()


class TokenRequest(BaseModel):
    client_id: str
    client_secret: str


@app.get("/health")
def health():
    return {"status": "ok", "time": datetime.now(timezone.utc).isoformat()}


@app.post("/auth/token")
def get_token(body: TokenRequest):
    if body.client_id != CLIENT_ID or body.client_secret != CLIENT_SECRET:
        raise HTTPException(status_code=401, detail="invalid client credentials")
    token = secrets.token_urlsafe(24)
    TOKENS[token] = time.time() + TOKEN_TTL
    return {"access_token": token, "token_type": "Bearer", "expires_in": TOKEN_TTL}


def _check_token(authorization: Optional[str]):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="missing bearer token")
    token = authorization.split(" ", 1)[1]
    expiry = TOKENS.get(token)
    if expiry is None:
        raise HTTPException(status_code=401, detail="invalid token")
    if time.time() > expiry:
        TOKENS.pop(token, None)
        raise HTTPException(status_code=401, detail="token expired")


@app.get("/v1/readings")
def get_readings(
    page: int = Query(1, ge=1),
    page_size: int = Query(MAX_PAGE_SIZE, ge=1),
    since: Optional[str] = Query(None, description="ISO timestamp, e.g. 2026-11-10T00:00:00Z. Returns readings with observed_at >= since."),
    authorization: Optional[str] = Header(None),
):
    _check_token(authorization)
    time.sleep(random.uniform(MIN_DELAY, MAX_DELAY))

    roll = random.random()
    if roll < RATE_LIMIT_RATE:
        return JSONResponse(status_code=429, content={"detail": "rate limit exceeded"}, headers={"Retry-After": "3"})
    if roll < RATE_LIMIT_RATE + FAILURE_RATE:
        code = random.choice([500, 503])
        return JSONResponse(status_code=code, content={"detail": "upstream error"})

    page_size = min(page_size, MAX_PAGE_SIZE)
    with DATA_LOCK:
        snapshot = list(DATA)
    rows = snapshot
    if since:
        rows = [r for r in snapshot if isinstance(r["observed_at"], str) and r["observed_at"][:4].isdigit() and r["observed_at"] >= since]
    total = len(rows)
    total_pages = (total + page_size - 1) // page_size
    start = (page - 1) * page_size
    return {
        "page": page,
        "page_size": page_size,
        "total_records": total,
        "total_pages": total_pages,
        "data": rows[start:start + page_size],
    }
