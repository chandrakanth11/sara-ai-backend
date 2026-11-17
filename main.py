import os
import json
import sqlite3
import asyncio
import logging
import wave
import io
import secrets
import httpx
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from contextlib import asynccontextmanager, contextmanager
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Header, Request, Response
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

try:
    from google import genai
    from google.genai import types
except ImportError:
    genai = None
    types = None

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("sara-ai")

DEVICE_ID = os.getenv("DEVICE_ID", "ESP32_001")
DEVICE_AUTH_TOKEN = os.getenv("DEVICE_AUTH_TOKEN", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
TIMEZONE = ZoneInfo(os.getenv("SARA_TIMEZONE", "Asia/Kolkata"))
DB_PATH = os.getenv("SARA_DB_PATH", "sara_data.db")
PARENT_DASHBOARD_TOKEN = os.getenv("PARENT_DASHBOARD_TOKEN", "").strip()
PARENT_PHONE_NUMBERS = [x.strip() for x in os.getenv("PARENT_PHONE_NUMBERS", "").split(",") if x.strip()]
TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID", "").strip()
TWILIO_AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN", "").strip()
TWILIO_SMS_FROM = os.getenv("TWILIO_SMS_FROM", "").strip()
TWILIO_WHATSAPP_FROM = os.getenv("TWILIO_WHATSAPP_FROM", "").strip()

TRACKS = {
    "welcome": 1, "reminder": 2, "celebration": 3, "sos": 4,
    "water": 5, "study": 6, "encouragement": 7, "retry": 8,
}
clients: dict[str, WebSocket] = {}
client_lock = asyncio.Lock()
scheduler_task = None
notification_task = None


@contextmanager
def db():
    con = sqlite3.connect(DB_PATH, timeout=20)
    con.row_factory = sqlite3.Row
    try:
        yield con
    finally:
        con.close()


def init_db():
    with db() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS routines (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT NOT NULL, at_time TEXT NOT NULL, prompt TEXT NOT NULL,
            track INTEGER NOT NULL DEFAULT 2,
            days TEXT NOT NULL DEFAULT '[0,1,2,3,4,5,6]',
            enabled INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS fired (
            routine_id INTEGER NOT NULL, fire_date TEXT NOT NULL,
            PRIMARY KEY (routine_id, fire_date))""")
        con.execute("""CREATE TABLE IF NOT EXISTS pending (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            payload TEXT NOT NULL, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            event TEXT NOT NULL, detail TEXT, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS device_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            level TEXT NOT NULL DEFAULT 'INFO', message TEXT NOT NULL,
            created_at TEXT NOT NULL)""")
        con.execute("CREATE INDEX IF NOT EXISTS idx_events_device_created ON events(device_id, created_at)")
        con.execute("CREATE INDEX IF NOT EXISTS idx_device_logs_device_created ON device_logs(device_id, created_at)")
        con.execute("""CREATE TABLE IF NOT EXISTS locations (
            device_id TEXT PRIMARY KEY, latitude REAL, longitude REAL,
            gps_fix INTEGER NOT NULL DEFAULT 0, satellites INTEGER,
            gps_age_ms INTEGER, gps_time TEXT, updated_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS location_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            latitude REAL NOT NULL, longitude REAL NOT NULL,
            satellites INTEGER, gps_time TEXT, updated_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS sos_alerts (
            alert_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, detail TEXT,
            latitude REAL, longitude REAL, location_available INTEGER NOT NULL DEFAULT 0,
            location_is_last_known INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT, alert_id TEXT NOT NULL,
            device_id TEXT NOT NULL, channel TEXT NOT NULL, recipient TEXT NOT NULL,
            body TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
            provider_sid TEXT, next_attempt_at TEXT, created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL, UNIQUE(alert_id, channel, recipient))""")
        # Safe additive migration for databases created by an earlier safety build.
        sos_columns = {row[1] for row in con.execute("PRAGMA table_info(sos_alerts)").fetchall()}
        if "location_is_last_known" not in sos_columns:
            con.execute("ALTER TABLE sos_alerts ADD COLUMN location_is_last_known INTEGER NOT NULL DEFAULT 0")
        con.commit()


def now_local():
    return datetime.now(TIMEZONE)


def log_event(device_id: str, event: str, detail: str = ""):
    with db() as con:
        con.execute(
            "INSERT INTO events(device_id,event,detail,created_at) VALUES(?,?,?,?)",
            (device_id, event, detail[:1000], datetime.now(timezone.utc).isoformat()),
        )
        con.commit()


async def deliver(device_id: str, payload: dict[str, Any]):
    raw = json.dumps(payload, ensure_ascii=False)
    async with client_lock:
        ws = clients.get(device_id)
    if ws:
        try:
            await ws.send_text(raw)
            return True
        except Exception:
            log.exception("WebSocket send failed")
    with db() as con:
        con.execute(
            "INSERT INTO pending(device_id,payload,created_at) VALUES(?,?,?)",
            (device_id, raw, datetime.now(timezone.utc).isoformat()),
        )
        con.commit()
    return False


async def flush_pending(device_id: str, ws: WebSocket):
    with db() as con:
        rows = con.execute(
            "SELECT id,payload FROM pending WHERE device_id=? ORDER BY id", (device_id,)
        ).fetchall()
    for row in rows:
        try:
            await ws.send_text(row["payload"])
            with db() as con:
                con.execute("DELETE FROM pending WHERE id=?", (row["id"],))
                con.commit()
        except Exception:
            log.exception("Could not send pending command")
            break



PARENT_SESSION_COOKIE = "sara_parent_session"
PARENT_SESSION_MAX_AGE = 12 * 60 * 60


def require_parent(request: Request, x_parent_token: str | None = None):
    """Accept a same-origin HttpOnly parent session, or a legacy explicit header."""
    if not PARENT_DASHBOARD_TOKEN:
        raise HTTPException(503, "Parent dashboard token is not configured on the server")
    supplied = x_parent_token or request.cookies.get(PARENT_SESSION_COOKIE, "")
    if not supplied or not secrets.compare_digest(supplied, PARENT_DASHBOARD_TOKEN):
        raise HTTPException(401, "Parent authorization required")


class ParentLoginRequest(BaseModel):
    token: str = Field(min_length=1, max_length=500)




def store_location(device_id: str, data: dict[str, Any]):
    fix = bool(data.get("gps_fix", data.get("latitude") is not None and data.get("longitude") is not None))
    lat = data.get("latitude")
    lon = data.get("longitude")
    if fix and lat is not None and lon is not None:
        lat, lon = float(lat), float(lon)
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            return
    else:
        lat = lon = None
    now = datetime.now(timezone.utc).isoformat()
    satellites = data.get("satellites")
    gps_age = data.get("gps_age_ms")
    gps_time = str(data.get("gps_time", ""))[:40] or None
    with db() as con:
        if fix and lat is not None and lon is not None:
            con.execute("""INSERT INTO locations(device_id,latitude,longitude,gps_fix,satellites,gps_age_ms,gps_time,updated_at)
                VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(device_id) DO UPDATE SET
                latitude=excluded.latitude, longitude=excluded.longitude, gps_fix=1,
                satellites=excluded.satellites, gps_age_ms=excluded.gps_age_ms,
                gps_time=excluded.gps_time, updated_at=excluded.updated_at""",
                (device_id, lat, lon, 1, satellites, gps_age, gps_time, now))
            con.execute("INSERT INTO location_history(device_id,latitude,longitude,satellites,gps_time,updated_at) VALUES(?,?,?,?,?,?)",
                        (device_id, lat, lon, satellites, gps_time, now))
        else:
            # Preserve the last valid coordinates, but mark current GPS reception as unavailable.
            con.execute("""INSERT INTO locations(device_id,gps_fix,satellites,gps_age_ms,gps_time,updated_at)
                VALUES(?,0,?,?,?,?) ON CONFLICT(device_id) DO UPDATE SET
                gps_fix=0, satellites=excluded.satellites, gps_age_ms=excluded.gps_age_ms,
                gps_time=excluded.gps_time, updated_at=excluded.updated_at""",
                (device_id, satellites, gps_age, gps_time, now))
        con.commit()


def current_location(device_id: str):
    with db() as con:
        row = con.execute("SELECT * FROM locations WHERE device_id=?", (device_id,)).fetchone()
    return dict(row) if row else None


async def twilio_send(channel: str, recipient: str, body: str):
    if not (TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN):
        raise RuntimeError("Twilio account credentials are not configured")
    if channel == "sms":
        sender = TWILIO_SMS_FROM
        to = recipient
    else:
        sender = TWILIO_WHATSAPP_FROM
        to = recipient if recipient.startswith("whatsapp:") else "whatsapp:" + recipient
        if sender and not sender.startswith("whatsapp:"):
            sender = "whatsapp:" + sender
    if not sender:
        raise RuntimeError(f"Twilio {channel} sender is not configured")
    url = f"https://api.twilio.com/2010-04-01/Accounts/{TWILIO_ACCOUNT_SID}/Messages.json"
    async with httpx.AsyncClient(timeout=15) as client:
        response = await client.post(url, data={"From": sender, "To": to, "Body": body},
                                     auth=(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN))
    response.raise_for_status()
    payload = response.json()
    return str(payload.get("sid", ""))


async def attempt_notification(notification_id: int):
    with db() as con:
        row = con.execute("SELECT * FROM notifications WHERE id=?", (notification_id,)).fetchone()
    if not row or row["status"] == "sent":
        return
    if not PARENT_PHONE_NUMBERS or not TWILIO_ACCOUNT_SID or not TWILIO_AUTH_TOKEN:
        with db() as con:
            con.execute("UPDATE notifications SET status='waiting_config',last_error=?,updated_at=? WHERE id=?",
                         ("Configure Twilio and PARENT_PHONE_NUMBERS", datetime.now(timezone.utc).isoformat(), notification_id))
            con.commit()
        return
    try:
        sid = await twilio_send(row["channel"], row["recipient"], row["body"])
        with db() as con:
            con.execute("UPDATE notifications SET status='sent',attempts=attempts+1,provider_sid=?,last_error=NULL,updated_at=? WHERE id=?",
                         (sid, datetime.now(timezone.utc).isoformat(), notification_id))
            con.commit()
        log.info("Parent %s notification sent; provider SID=%s", row["channel"], sid)
    except Exception as exc:
        attempts = int(row["attempts"]) + 1
        delay = min(300, 15 * (2 ** min(attempts, 4)))
        next_at = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() + delay, timezone.utc).isoformat()
        with db() as con:
            con.execute("UPDATE notifications SET status='retrying',attempts=?,last_error=?,next_attempt_at=?,updated_at=? WHERE id=?",
                         (attempts, type(exc).__name__, next_at, datetime.now(timezone.utc).isoformat(), notification_id))
            con.commit()
        log.warning("Parent notification failed (%s), attempt %d", type(exc).__name__, attempts)


async def notification_retry_loop():
    while True:
        try:
            now = datetime.now(timezone.utc).isoformat()
            if TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and PARENT_PHONE_NUMBERS:
                with db() as con:
                    rows = con.execute("SELECT id FROM notifications WHERE status IN ('pending','retrying','waiting_config') AND attempts < 5 AND (next_attempt_at IS NULL OR next_attempt_at<=?) ORDER BY id LIMIT 20", (now,)).fetchall()
            else:
                rows = []
            for row in rows:
                await attempt_notification(int(row["id"]))
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Notification retry loop failed")
        await asyncio.sleep(10)


async def create_sos_alert(device_id: str, data: dict[str, Any]):
    alert_id = str(data.get("alert_id") or f"{device_id}-{int(datetime.now(timezone.utc).timestamp())}")[:100]
    detail = str(data.get("message", "SOS button pressed"))[:500]
    # Prefer fresh coordinates carried in the SOS packet; otherwise use last known GPS fix.
    lat, lon = data.get("latitude"), data.get("longitude")
    has_fix = bool(data.get("gps_fix", lat is not None and lon is not None)) and lat is not None and lon is not None
    fresh_location = has_fix
    if has_fix:
        try:
            lat, lon = float(lat), float(lon)
            has_fix = -90 <= lat <= 90 and -180 <= lon <= 180
        except (TypeError, ValueError):
            has_fix = False
    if has_fix:
        store_location(device_id, {"gps_fix": True, "latitude": lat, "longitude": lon,
                                   "satellites": data.get("satellites"), "gps_age_ms": data.get("gps_age_ms")})
    else:
        fresh_location = False
        last = current_location(device_id)
        if last and last.get("latitude") is not None:
            lat, lon = last["latitude"], last["longitude"]
            has_fix = True
    created = datetime.now(timezone.utc).isoformat()
    with db() as con:
        cur = con.execute("INSERT OR IGNORE INTO sos_alerts(alert_id,device_id,detail,latitude,longitude,location_available,location_is_last_known,created_at) VALUES(?,?,?,?,?,?,?,?)",
                          (alert_id, device_id, detail, lat if has_fix else None, lon if has_fix else None, int(has_fix), int(has_fix and not fresh_location), created))
        con.commit()
        inserted = cur.rowcount == 1
    if inserted:
        maps = f"https://maps.google.com/?q={lat},{lon}" if has_fix else "GPS fix unavailable; showing last known location if available."
        if has_fix and fresh_location:
            place_text = f"GPS location at SOS time: {lat:.6f}, {lon:.6f}\nMap: https://maps.google.com/?q={lat},{lon}"
        elif has_fix:
            place_text = f"LAST KNOWN LOCATION (GPS was not fresh at SOS time): {lat:.6f}, {lon:.6f}\nMap: https://maps.google.com/?q={lat},{lon}"
        else:
            place_text = "Location: GPS fix unavailable; no previous location is stored."
        body = ("SARA AI SOS ALERT\nA child has pressed the SOS button.\n"
                f"Device: {device_id}\nTime (UTC): {created}\n{place_text}\n"
                "Please contact the child immediately. This is an automated device alert.")
        with db() as con:
            for channel in ("sms", "whatsapp"):
                for recipient in PARENT_PHONE_NUMBERS:
                    target = recipient if channel == "sms" else (recipient if recipient.startswith("whatsapp:") else "whatsapp:" + recipient)
                    con.execute("INSERT OR IGNORE INTO notifications(alert_id,device_id,channel,recipient,body,status,created_at,updated_at) VALUES(?,?,?,?,?,'pending',?,?)",
                                 (alert_id, device_id, channel, target, body, created, created))
            con.commit()
        log_event(device_id, "sos_alert", f"alert_id={alert_id}; location_available={has_fix}")
        with db() as con:
            ids = [r["id"] for r in con.execute("SELECT id FROM notifications WHERE alert_id=? AND status='pending'", (alert_id,)).fetchall()]
        for notification_id in ids:
            await attempt_notification(int(notification_id))
    return {"alert_id": alert_id, "location_available": has_fix,
            "location_is_last_known": bool(has_fix and not fresh_location),
            "latitude": lat if has_fix else None,
            "longitude": lon if has_fix else None, "duplicate": not inserted}


def fallback_reply(message: str):
    m = message.lower()
    if any(k in m for k in ("sos", "help me", "emergency", "scared", "hurt")):
        return "I am here. Please go to a trusted grown-up now.", TRACKS["sos"]
    if any(k in m for k in ("water", "thirst")):
        return "Good thinking! Take a few sips of water.", TRACKS["water"]
    if any(k in m for k in ("study", "homework", "learn")):
        return "Let's do one little step at a time. You can do it!", TRACKS["study"]
    if any(k in m for k in ("done", "finished", "complete")):
        return "Wonderful effort! You did it. I am proud of you!", TRACKS["celebration"]
    if any(k in m for k in ("hello", "hi", "hey")):
        return "Hello, little star! I am Sara. What shall we do next?", TRACKS["welcome"]
    return "I am listening. Tell me what you need, little star.", TRACKS["encouragement"]


def parse_ai_json(raw: str, fallback_text: str, fallback_track: int):
    raw = (raw or "").strip()
    if raw.startswith("```"):
        raw = raw.replace("```json", "").replace("```", "").strip()
    try:
        data = json.loads(raw)
        reply = str(data.get("reply", fallback_text))[:240]
        track = int(data.get("track", fallback_track))
        if track not in range(1, 9):
            track = fallback_track
        return reply or fallback_text, track
    except Exception:
        return fallback_text, fallback_track


async def make_ai_reply(message: str):
    fallback_text, fallback_track = fallback_reply(message)
    if not GEMINI_API_KEY or genai is None:
        return fallback_text, fallback_track, "fallback"
    prompt = f"""You are Sara, a gentle, caring routine companion for children aged 5 to 8.
Use simple, warm English and keep the response short.
Never ask for private information. If the child may be in danger, tell them to contact a trusted adult immediately. You are not an emergency service.
Choose one local MP3 track: 1 welcome, 2 reminder, 3 celebration, 4 SOS,
5 water, 6 study, 7 encouragement, 8 retry.
Return only JSON: {{"reply":"short response","track":7}}
Child's message: {message[:500]}"""
    try:
        client = genai.Client(api_key=GEMINI_API_KEY)
        result = await asyncio.to_thread(
            client.models.generate_content, model=GEMINI_MODEL, contents=prompt
        )
        reply, track = parse_ai_json(result.text, fallback_text, fallback_track)
        return reply, track, "gemini"
    except Exception as exc:
        log.warning("Gemini text request failed: %s", type(exc).__name__)
        return fallback_text, fallback_track, "fallback"


async def understand_audio(wav_bytes: bytes):
    """Transcribe and respond to one short WAV recording using Gemini audio input."""
    fallback_text = "I couldn't hear that clearly. Please try saying it again."
    if not GEMINI_API_KEY or genai is None or types is None:
        return "", fallback_text, TRACKS["retry"], "fallback"
    try:
        # Reject malformed or oversized uploads before sending them to the model.
        if len(wav_bytes) < 1000 or len(wav_bytes) > 90000:
            return "", fallback_text, TRACKS["retry"], "invalid_audio"
        with wave.open(io.BytesIO(wav_bytes), "rb") as wav:
            if wav.getnchannels() != 1 or wav.getsampwidth() != 2:
                return "", fallback_text, TRACKS["retry"], "invalid_wav"
            if wav.getframerate() != 8000:
                return "", fallback_text, TRACKS["retry"], "unsupported_rate"
            if wav.getnframes() < 3000:
                return "", fallback_text, TRACKS["retry"], "audio_too_short"

        prompt = """Listen to this short recording from a child.
First identify the spoken words, then respond as Sara, a gentle routine companion for children aged 5 to 8.
Use simple, warm English. Keep the reply under 20 words.
Never ask for private information. If the child sounds unsafe or asks for help, advise them to find a trusted adult immediately.
Choose one local MP3 track: 1 welcome, 2 reminder, 3 celebration, 4 SOS,
5 water, 6 study, 7 encouragement, 8 retry.
Return ONLY JSON in this exact shape:
{"transcript":"what the child said","reply":"Sara's short answer","track":7}
If speech is unclear, transcript should be "" and use track 8."""
        client = genai.Client(api_key=GEMINI_API_KEY)
        audio_part = types.Part.from_bytes(data=wav_bytes, mime_type="audio/wav")
        result = await asyncio.to_thread(
            client.models.generate_content,
            model=GEMINI_MODEL,
            contents=[prompt, audio_part],
        )
        raw = (result.text or "").strip()
        if raw.startswith("```"):
            raw = raw.replace("```json", "").replace("```", "").strip()
        data = json.loads(raw)
        transcript = str(data.get("transcript", ""))[:300]
        reply = str(data.get("reply", fallback_text))[:240]
        track = int(data.get("track", TRACKS["retry"]))
        if track not in range(1, 9):
            track = TRACKS["retry"]
        return transcript, reply or fallback_text, track, "gemini_audio"
    except Exception as exc:
        log.warning("Gemini audio request failed: %s", type(exc).__name__)
        return "", fallback_text, TRACKS["retry"], "audio_error"


async def send_voice_response(device_id: str, reply: str, track: int, source: str, **extra):
    """Send text and a local DFPlayer track command; no generated audio hardware required."""
    payload = {
        "type": "sara_action",
        "action": "play_track",
        "track": track,
        "text": reply[:240],
        "source": source,
        **extra,
    }
    delivered = await deliver(device_id, payload)
    log.info("Sent Sara text + DFPlayer track %s to %s (connected=%s)", track, device_id, delivered)
    return delivered


async def send_sara_action(device_id: str, reply: str, track: int, source: str, **extra):
    payload = {
        "type": "sara_action", "action": "play_track",
        "track": track, "text": reply, "source": source,
    }
    payload.update(extra)
    await deliver(device_id, payload)


async def respond_to_device_event(device_id: str, event: str, detail: str = ""):
    if event == "start":
        # START is the push-to-talk trigger; do not speak over the child's recording.
        log_event(device_id, "listening_started", detail or "Push-to-talk started")
        return
    elif event == "done":
        reply, track, mode = await make_ai_reply("I finished my task. Please celebrate with me.")
    elif event == "sos":
        reply, track, mode = "I heard you. Please go to a trusted grown-up now.", TRACKS["sos"], "safety"
    else:
        reply, track, mode = await make_ai_reply(detail or event)
    await send_voice_response(device_id, reply, track, "device_event", event=event, mode=mode)
    log_event(device_id, event, detail or reply)


async def scheduler_loop():
    while True:
        try:
            current = now_local()
            date_key = current.date().isoformat()
            minute_key = current.strftime("%H:%M")
            weekday = current.weekday()
            with db() as con:
                routines = con.execute(
                    "SELECT * FROM routines WHERE enabled=1 AND at_time=?", (minute_key,)
                ).fetchall()
            for routine in routines:
                if weekday not in json.loads(routine["days"]):
                    continue
                with db() as con:
                    cur = con.execute(
                        "INSERT OR IGNORE INTO fired(routine_id,fire_date) VALUES(?,?)",
                        (routine["id"], date_key),
                    )
                    con.commit()
                    should_fire = cur.rowcount == 1
                if should_fire:
                    await send_sara_action(
                        DEVICE_ID, routine["prompt"], int(routine["track"]), "schedule",
                        routine_id=int(routine["id"]), routine_title=routine["title"],
                        status="reminder",
                    )
                    log_event(DEVICE_ID, "routine_due", routine["title"])
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Scheduler error")
        await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global scheduler_task, notification_task
    init_db()
    scheduler_task = asyncio.create_task(scheduler_loop())
    notification_task = asyncio.create_task(notification_retry_loop())
    yield
    for task in (scheduler_task, notification_task):
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


app = FastAPI(title="Sara AI", version="4.0.0", lifespan=lifespan)


@app.post("/api/v1/parent/login")
def parent_login(req: ParentLoginRequest, response: Response):
    if not PARENT_DASHBOARD_TOKEN:
        raise HTTPException(503, "Parent dashboard token is not configured on the server")
    if not secrets.compare_digest(req.token, PARENT_DASHBOARD_TOKEN):
        raise HTTPException(401, "Invalid parent token")
    # Render serves the dashboard over HTTPS. HttpOnly prevents page JavaScript
    # from reading the credential; SameSite=Strict limits cross-site cookie use.
    response.set_cookie(
        key=PARENT_SESSION_COOKIE,
        value=PARENT_DASHBOARD_TOKEN,
        max_age=PARENT_SESSION_MAX_AGE,
        httponly=True,
        secure=True,
        samesite="strict",
        path="/api/v1",
    )
    return {"ok": True, "expires_in": PARENT_SESSION_MAX_AGE}


@app.post("/api/v1/parent/logout")
def parent_logout(response: Response):
    response.delete_cookie(PARENT_SESSION_COOKIE, path="/api/v1", secure=True, httponly=True, samesite="strict")
    return {"ok": True}


@app.get("/api/v1/parent/session")
def parent_session(request: Request):
    try:
        require_parent(request)
        return {"authenticated": True}
    except HTTPException as exc:
        if exc.status_code in (401, 503):
            return {"authenticated": False, "reason": exc.detail}
        raise


class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=500)
    device_id: str = DEVICE_ID


class RoutineRequest(BaseModel):
    title: str = Field(min_length=1, max_length=80)
    time: str = Field(pattern=r"^([01]\d|2[0-3]):[0-5]\d$")
    prompt: str = Field(min_length=1, max_length=240)
    track: int = Field(ge=1, le=99)
    days: list[int] = Field(default_factory=lambda: list(range(7)))
    enabled: bool = True


@app.get("/health")
def health():
    return {"status": "ok", "service": "Sara AI", "version": "4.0.0"}


@app.get("/", response_class=HTMLResponse)
def home():
    path = os.path.join("static", "index.html")
    if not os.path.exists(path):
        return HTMLResponse("<h1>Sara AI backend is running</h1>")
    with open(path, encoding="utf-8") as f:
        return f.read()


@app.get("/api/v1/config")
def config():
    return {
        "device_id": DEVICE_ID,
        "websocket_path": f"/ws/voice/{DEVICE_ID}",
        "ai_enabled": bool(GEMINI_API_KEY),
        "ai_provider": "Google Gemini",
        "audio_input": "8kHz mono PCM WAV over authenticated WebSocket",
        "audio_output": "DFPlayer prerecorded MP3 fallback selected by AI response",
        "timezone": str(TIMEZONE),
        "track_map": TRACKS,
        "parent_safety": {
            "gps_sharing": "periodic_and_sos",
            "sos_channels": ["sms", "whatsapp"],
            "parent_dashboard_token_configured": bool(PARENT_DASHBOARD_TOKEN),
            "device_auth_configured": bool(DEVICE_AUTH_TOKEN),
            "notification_provider_configured": bool(TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and TWILIO_SMS_FROM and TWILIO_WHATSAPP_FROM and PARENT_PHONE_NUMBERS),
        },
    }


@app.get("/api/v1/status/{device_id}")
def status(device_id: str):
    with db() as con:
        row = con.execute(
            "SELECT created_at FROM events WHERE device_id=? ORDER BY id DESC LIMIT 1",
            (device_id,),
        ).fetchone()
    return {
        "device_id": device_id, "connected": device_id in clients,
        "last_seen": row["created_at"] if row else None, "timezone": str(TIMEZONE),
    }


@app.get("/api/v1/routines")
def get_routines(request: Request, x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    with db() as con:
        rows = con.execute("SELECT * FROM routines ORDER BY at_time,id").fetchall()
    return [{
        "id": r["id"], "title": r["title"], "time": r["at_time"],
        "prompt": r["prompt"], "track": r["track"],
        "days": json.loads(r["days"]), "enabled": bool(r["enabled"]),
    } for r in rows]


@app.post("/api/v1/routines")
def create_routine(req: RoutineRequest, request: Request, x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    if any(day not in range(7) for day in req.days):
        raise HTTPException(400, "Days must use 0=Monday through 6=Sunday")
    with db() as con:
        cur = con.execute(
            """INSERT INTO routines(title,at_time,prompt,track,days,enabled,created_at)
            VALUES(?,?,?,?,?,?,?)""",
            (req.title, req.time, req.prompt, req.track, json.dumps(req.days),
             int(req.enabled), datetime.now(timezone.utc).isoformat()),
        )
        con.commit()
        routine_id = cur.lastrowid
    return {"ok": True, "id": routine_id}


@app.put("/api/v1/routines/{routine_id}")
def update_routine(routine_id: int, req: RoutineRequest, request: Request, x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    if any(day not in range(7) for day in req.days):
        raise HTTPException(400, "Days must use 0=Monday through 6=Sunday")
    with db() as con:
        cur = con.execute(
            """UPDATE routines SET title=?,at_time=?,prompt=?,track=?,days=?,enabled=?
            WHERE id=?""",
            (req.title, req.time, req.prompt, req.track, json.dumps(req.days),
             int(req.enabled), routine_id),
        )
        con.commit()
    if cur.rowcount == 0:
        raise HTTPException(404, "Routine not found")
    return {"ok": True}


@app.delete("/api/v1/routines/{routine_id}")
def delete_routine(routine_id: int, request: Request, x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    with db() as con:
        cur = con.execute("DELETE FROM routines WHERE id=?", (routine_id,))
        con.commit()
    if cur.rowcount == 0:
        raise HTTPException(404, "Routine not found")
    return {"ok": True}


def _date_bounds(from_date: str | None, to_date: str | None):
    """Convert inclusive dashboard-local dates into UTC ISO timestamp bounds."""
    start = end = None
    try:
        if from_date:
            local_start = datetime.strptime(from_date, "%Y-%m-%d").replace(tzinfo=TIMEZONE)
            start = local_start.astimezone(timezone.utc).isoformat()
        if to_date:
            local_end = datetime.strptime(to_date, "%Y-%m-%d").replace(tzinfo=TIMEZONE)                .replace(hour=23, minute=59, second=59, microsecond=999999)
            end = local_end.astimezone(timezone.utc).isoformat()
    except ValueError:
        raise HTTPException(400, "Dates must use YYYY-MM-DD")
    return start, end


@app.get("/api/v1/events")
def get_events(request: Request, limit: int = 100, event: str | None = None,
               from_date: str | None = None, to_date: str | None = None,
               x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    limit = max(1, min(limit, 1000))
    start, end = _date_bounds(from_date, to_date)
    clauses, params = ["device_id=?"], [DEVICE_ID]
    if event:
        clauses.append("event=?"); params.append(event[:50])
    if start:
        clauses.append("created_at>=?"); params.append(start)
    if end:
        clauses.append("created_at<=?"); params.append(end)
    params.append(limit)
    with db() as con:
        rows = con.execute(f"SELECT * FROM events WHERE {' AND '.join(clauses)} ORDER BY id DESC LIMIT ?", params).fetchall()
    return [dict(row) for row in rows]


@app.get("/api/v1/device-logs")
def get_device_logs(request: Request, limit: int = 500, level: str | None = None,
                    from_date: str | None = None, to_date: str | None = None,
                    x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    limit = max(1, min(limit, 5000))
    start, end = _date_bounds(from_date, to_date)
    clauses, params = ["device_id=?"], [DEVICE_ID]
    if level and level.upper() in ("INFO", "WARN", "ERROR", "DEBUG"):
        clauses.append("level=?"); params.append(level.upper())
    if start:
        clauses.append("created_at>=?"); params.append(start)
    if end:
        clauses.append("created_at<=?"); params.append(end)
    params.append(limit)
    with db() as con:
        rows = con.execute(f"SELECT * FROM device_logs WHERE {' AND '.join(clauses)} ORDER BY id DESC LIMIT ?", params).fetchall()
    return [dict(row) for row in rows]



@app.get("/api/v1/parent/safety")
def parent_safety(request: Request, x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    location = current_location(DEVICE_ID)
    with db() as con:
        alerts = con.execute("SELECT alert_id,device_id,detail,latitude,longitude,location_available,location_is_last_known,created_at FROM sos_alerts ORDER BY created_at DESC LIMIT 20").fetchall()
        notices = con.execute("SELECT alert_id,channel,recipient,status,attempts,last_error,provider_sid,updated_at FROM notifications ORDER BY id DESC LIMIT 40").fetchall()
    return {
        "device_id": DEVICE_ID,
        "connected": DEVICE_ID in clients,
        "location": location,
        "sos_alerts": [dict(r) for r in alerts],
        "notifications": [dict(r) for r in notices],
        "notification_setup": {
            "parent_numbers_configured": bool(PARENT_PHONE_NUMBERS),
            "twilio_sms_configured": bool(TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and TWILIO_SMS_FROM),
            "twilio_whatsapp_configured": bool(TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and TWILIO_WHATSAPP_FROM),
        },
    }


@app.get("/api/v1/parent/location/history")
def parent_location_history(request: Request, limit: int = 100, x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    limit = max(1, min(limit, 500))
    with db() as con:
        rows = con.execute("SELECT latitude,longitude,satellites,gps_time,updated_at FROM location_history WHERE device_id=? ORDER BY id DESC LIMIT ?", (DEVICE_ID, limit)).fetchall()
    return [dict(r) for r in rows]


@app.post("/api/v1/parent/notifications/test")
async def parent_notification_test(request: Request, x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    if not PARENT_PHONE_NUMBERS:
        raise HTTPException(503, "Set PARENT_PHONE_NUMBERS in the server environment")
    test_id = f"test-{int(datetime.now(timezone.utc).timestamp())}"
    now = datetime.now(timezone.utc).isoformat()
    body = "SARA AI TEST MESSAGE\nParent safety notifications are configured. This is a test, not an emergency."
    with db() as con:
        for channel in ("sms", "whatsapp"):
            for recipient in PARENT_PHONE_NUMBERS:
                target = recipient if channel == "sms" else (recipient if recipient.startswith("whatsapp:") else "whatsapp:" + recipient)
                con.execute("INSERT OR IGNORE INTO notifications(alert_id,device_id,channel,recipient,body,status,created_at,updated_at) VALUES(?,?,?,?,?,'pending',?,?)",
                             (test_id, DEVICE_ID, channel, target, body, now, now))
        con.commit()
        ids = [r["id"] for r in con.execute("SELECT id FROM notifications WHERE alert_id=?", (test_id,)).fetchall()]
    for notification_id in ids:
        await attempt_notification(int(notification_id))
    return {"ok": True, "message": "Test notification queued; check delivery status below."}


@app.post("/api/v1/chat")
async def chat(req: ChatRequest, request: Request, x_parent_token: str | None = Header(default=None)):
    require_parent(request, x_parent_token)
    reply, track, mode = await make_ai_reply(req.message)
    delivered = await send_voice_response(req.device_id, reply, track, "dashboard_chat", mode=mode)
    log_event(req.device_id, "dashboard_chat", req.message)
    return {
        "device_id": req.device_id, "reply": reply, "track": track, "mode": mode,
        "device_command_queued_or_sent": True, "device_connected": delivered,
    }


@app.websocket("/ws/voice/{device_id}")
async def device_ws(ws: WebSocket, device_id: str):
    await ws.accept()
    # Require a device-auth first frame before accepting telemetry or SOS events.
    try:
        if not DEVICE_AUTH_TOKEN:
            await ws.close(code=1011, reason="Device authentication is not configured")
            return
        auth_raw = await asyncio.wait_for(ws.receive_text(), timeout=10)
        auth_data = json.loads(auth_raw)
        supplied_token = str(auth_data.get("token", "")) if auth_data.get("type") == "device_auth" else ""
        if not supplied_token or not secrets.compare_digest(supplied_token, DEVICE_AUTH_TOKEN):
            await ws.close(code=1008, reason="Device authorization failed")
            return
    except Exception:
        try:
            await ws.close(code=1008, reason="Device authorization failed")
        except Exception:
            pass
        return
    async with client_lock:
        clients[device_id] = ws
    log_event(device_id, "device_online", "Authenticated WebSocket connected")
    await flush_pending(device_id, ws)
    try:
        await ws.send_json({
            "type": "sara_action", "action": "display",
            "text": "Sara AI connected", "track": 0,
        })
        while True:
            packet = await ws.receive()
            if packet.get("type") == "websocket.disconnect":
                break
            if packet.get("bytes") is not None:
                wav_bytes = packet["bytes"]
                log.info("Received audio: %d bytes from %s", len(wav_bytes), device_id)
                transcript, reply, track, mode = await understand_audio(wav_bytes)
                await send_voice_response(
                    device_id, reply, track, "voice",
                    transcript=transcript, mode=mode,
                )
                log_event(device_id, "voice_input", transcript or "No transcript")
                continue

            raw = packet.get("text") or ""
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = {"type": "chat", "message": raw}
            msg_type = data.get("type", "")

            if msg_type in ("device_log", "serial_log"):
                # Logs arrive only after the authenticated device WebSocket is established.
                level = str(data.get("level", "INFO")).upper()[:10]
                if level not in ("INFO", "WARN", "ERROR", "DEBUG"):
                    level = "INFO"
                message = str(data.get("message", data.get("line", "")))[:500]
                if message.strip():
                    with db() as con:
                        con.execute(
                            "INSERT INTO device_logs(device_id,level,message,created_at) VALUES(?,?,?,?)",
                            (device_id, level, message, datetime.now(timezone.utc).isoformat()),
                        )
                        con.commit()
                continue

            if msg_type in ("device_event", "event"):
                event = str(data.get("event", "event"))[:50]
                detail = str(data.get("message", data.get("detail", "")))[:500]
                if event == "sos":
                    result = await create_sos_alert(device_id, data)
                    await ws.send_json({"type": "sos_ack", **result})
                    await send_voice_response(device_id, "Your SOS alert has been sent to the parent notification service. Please stay near a trusted adult.", TRACKS["sos"], "sos_ack", event="sos")
                    log_event(device_id, "sos_button", detail or "SOS button pressed")
                else:
                    await respond_to_device_event(device_id, event, detail)
            elif msg_type == "chat" or data.get("message"):
                message = str(data.get("message", ""))[:500]
                reply, track, mode = await make_ai_reply(message)
                await send_voice_response(
                    device_id, reply, track, "device_chat", mode=mode
                )
                log_event(device_id, "device_chat", message)
            elif msg_type == "sensor":
                if "latitude" in data or "gps_fix" in data:
                    store_location(device_id, data)
                log_event(device_id, "sensor", json.dumps(data)[:900])
            elif msg_type == "routine_complete":
                log_event(device_id, "routine_complete", str(data.get("routine_id", "")))
                await send_sara_action(
                    device_id, "Wonderful work! You completed your routine!",
                    TRACKS["celebration"], "routine_complete",
                )
            else:
                await ws.send_json({"type": "ack", "message": "Event received"})
    except WebSocketDisconnect:
        pass
    except Exception:
        log.exception("WebSocket error for %s", device_id)
    finally:
        async with client_lock:
            if clients.get(device_id) is ws:
                clients.pop(device_id, None)
        log_event(device_id, "device_offline", "WebSocket disconnected")
