import os
import json
import sqlite3
import asyncio
import logging
import wave
import io
import secrets
import hashlib
import re
import sys
import time
import httpx
from array import array
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from contextlib import asynccontextmanager, contextmanager
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Header, Request, Response
from fastapi.responses import HTMLResponse, StreamingResponse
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
SARA_TTS_MODEL = os.getenv("SARA_TTS_MODEL", "gemini-3.8-flash-tts").strip()
SARA_TTS_VOICE = os.getenv("SARA_TTS_VOICE", "Kore").strip()
TIMEZONE = ZoneInfo(os.getenv("SARA_TIMEZONE", "Asia/Kolkata"))
DB_PATH = os.getenv("SARA_DB_PATH", "sara_data.db")
PARENT_DASHBOARD_TOKEN = os.getenv("PARENT_DASHBOARD_TOKEN", "").strip()
PARENT_PHONE_NUMBERS = [x.strip() for x in os.getenv("PARENT_PHONE_NUMBERS", "").split(",") if x.strip()]
TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID", "").strip()
TWILIO_AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN", "").strip()
TWILIO_SMS_FROM = os.getenv("TWILIO_SMS_FROM", "").strip()
TWILIO_WHATSAPP_FROM = os.getenv("TWILIO_WHATSAPP_FROM", "").strip()

TRACKS = {
    "welcome": 1, "reminder": 2, "celebration": 3, "sos": 32,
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
            enabled INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL,
            parent_id INTEGER, device_id TEXT)""")
        con.execute("""CREATE TABLE IF NOT EXISTS fired (
            routine_id INTEGER NOT NULL, fire_date TEXT NOT NULL,
            PRIMARY KEY (routine_id, fire_date))""")
        # One durable execution record per scheduled routine occurrence.
        con.execute("""CREATE TABLE IF NOT EXISTS routine_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            routine_id INTEGER NOT NULL, device_id TEXT NOT NULL,
            scheduled_date TEXT NOT NULL, title TEXT NOT NULL,
            prompt TEXT NOT NULL, track INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'due',
            created_at TEXT NOT NULL, delivered_at TEXT, completed_at TEXT,
            UNIQUE(routine_id, scheduled_date))""")
        con.execute("CREATE INDEX IF NOT EXISTS idx_routine_runs_device_status ON routine_runs(device_id,status)")
        run_columns = {row[1] for row in con.execute("PRAGMA table_info(routine_runs)").fetchall()}
        if "plays" not in run_columns:
            con.execute("ALTER TABLE routine_runs ADD COLUMN plays INTEGER NOT NULL DEFAULT 0")
        if "completed_offline" not in run_columns:
            con.execute("ALTER TABLE routine_runs ADD COLUMN completed_offline INTEGER NOT NULL DEFAULT 0")
        if "origin" not in run_columns:
            con.execute("ALTER TABLE routine_runs ADD COLUMN origin TEXT NOT NULL DEFAULT 'backend'")
        # Duplicate-safe device events (DONE/SOS replayed from the wearable's offline queue).
        con.execute("""CREATE TABLE IF NOT EXISTS device_events (
            event_id TEXT PRIMARY KEY, device_id TEXT NOT NULL, kind TEXT NOT NULL,
            created_at TEXT NOT NULL)""")
        routine_columns = {row[1] for row in con.execute("PRAGMA table_info(routines)").fetchall()}
        if "parent_id" not in routine_columns:
            con.execute("ALTER TABLE routines ADD COLUMN parent_id INTEGER")
        if "device_id" not in routine_columns:
            con.execute("ALTER TABLE routines ADD COLUMN device_id TEXT")
        con.execute("CREATE INDEX IF NOT EXISTS idx_routines_owner_device ON routines(parent_id, device_id, at_time)")
        con.execute("""CREATE TABLE IF NOT EXISTS pending (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            payload TEXT NOT NULL, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            event TEXT NOT NULL, detail TEXT, created_at TEXT NOT NULL)""")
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
        con.execute("""CREATE TABLE IF NOT EXISTS companion_settings (
            device_id TEXT PRIMARY KEY,
            conversation_enabled INTEGER NOT NULL DEFAULT 1,
            learning_enabled INTEGER NOT NULL DEFAULT 1,
            mood_enabled INTEGER NOT NULL DEFAULT 1,
            updated_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS mood_checkins (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            mood TEXT NOT NULL, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS learning_activity (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            activity TEXT NOT NULL, level TEXT NOT NULL, outcome TEXT NOT NULL DEFAULT 'started',
            created_at TEXT NOT NULL)""")
        con.execute("CREATE INDEX IF NOT EXISTS idx_mood_device_date ON mood_checkins(device_id,created_at)")
        con.execute("CREATE INDEX IF NOT EXISTS idx_learning_device_date ON learning_activity(device_id,created_at)")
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



def require_parent(x_parent_token: str | None):
    if not PARENT_DASHBOARD_TOKEN:
        raise HTTPException(503, "Parent dashboard token is not configured on the server")
    if not x_parent_token or not secrets.compare_digest(x_parent_token, PARENT_DASHBOARD_TOKEN):
        raise HTTPException(401, "Parent authorization required")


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



MOOD_VALUES = {"happy", "sad", "tired", "worried", "angry"}
LEARNING_ACTIVITIES = {"maths", "english", "general_knowledge", "story", "quiz"}
LEARNING_LEVELS = {"easy", "medium", "challenge"}

def companion_settings(device_id: str):
    with db() as con:
        row = con.execute("SELECT * FROM companion_settings WHERE device_id=?", (device_id,)).fetchone()
        if not row:
            now = datetime.now(timezone.utc).isoformat()
            con.execute("INSERT OR IGNORE INTO companion_settings(device_id,updated_at) VALUES(?,?)", (device_id, now))
            con.commit()
            row = con.execute("SELECT * FROM companion_settings WHERE device_id=?", (device_id,)).fetchone()
    return {
        "device_id": device_id,
        "conversation_enabled": bool(row["conversation_enabled"]),
        "learning_enabled": bool(row["learning_enabled"]),
        "mood_enabled": bool(row["mood_enabled"]),
        "updated_at": row["updated_at"],
    }

async def make_learning_reply(activity: str, level: str, question: str = ""):
    activity = activity if activity in LEARNING_ACTIVITIES else "quiz"
    level = level if level in LEARNING_LEVELS else "easy"
    fallback = {
        "maths": "Let's count together! What is 2 plus 3?",
        "english": "Let's learn a word: bright means full of light!",
        "general_knowledge": "A day has 24 hours. Can you tell me what comes after morning?",
        "story": "Once a little star helped a friend find the way home. What do you think happened next?",
        "quiz": "Here is a fun question: how many legs does a spider have?",
    }[activity]
    if not GEMINI_API_KEY or genai is None:
        return fallback, TRACKS["study"], "offline_fallback"
    prompt = f"""You are Sara, a gentle, encouraging learning companion for a child aged 5 to 8.
Activity: {activity}. Difficulty: {level}.
Use simple, age-appropriate English. Give one short prompt or explanation at a time.
For maths, English and quizzes, encourage the child to try; do not shame mistakes.
For stories, use safe, kind, non-frightening themes.
Never ask for the child's name, address, school, phone number, passwords or other private information.
If the child mentions danger, injury or fear, tell them to go to a trusted grown-up immediately.
Keep your response under 35 words. Return only the response text.
Child's request: {question[:240]}"""
    try:
        client = genai.Client(api_key=GEMINI_API_KEY)
        result = await asyncio.to_thread(client.models.generate_content, model=GEMINI_MODEL, contents=prompt)
        reply = " ".join((result.text or "").split())[:240]
        return (reply or fallback), TRACKS["study"], "gemini_learning"
    except Exception as exc:
        log.warning("Learning response failed: %s", type(exc).__name__)
        return fallback, TRACKS["study"], "offline_fallback"

def offline_command_reply(command: str):
    key = " ".join(str(command).lower().strip().replace("_", " ").split())
    commands = {
        "hello": ("Hello, little star! I am Sara. What shall we do next?", TRACKS["welcome"]),
        "repeat": ("Of course! I can repeat your last reminder.", TRACKS["retry"]),
        "help": ("I am here with you. Please go to a trusted grown-up if you need help.", TRACKS["sos"]),
        "what next": ("Let's check your next routine. You can do it!", TRACKS["reminder"]),
        "water": ("Time for a few sips of water!", TRACKS["water"]),
        "study": ("Let's learn one little thing together!", TRACKS["study"]),
        "stop": ("Okay. I will be quiet now.", TRACKS["retry"]),
        "sos": ("Please go to a trusted grown-up now. Your SOS button is always available.", TRACKS["sos"]),
    }
    return commands.get(key, ("I did not understand. Try saying help, water, study or repeat.", TRACKS["retry"]))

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
        if track not in set(range(1, 9)) | {32}:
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
Choose one local MP3 track: 1 welcome, 2 reminder, 3 celebration,
5 water, 6 study, 7 encouragement, 8 retry, 32 SOS.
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


async def generate_sara_speech(text: str) -> bytes:
    """Generate a WAV speech response with Gemini TTS. Does not change DFPlayer behavior."""
    if not GEMINI_API_KEY or genai is None or types is None:
        raise RuntimeError("Gemini is not configured")

    clean_text = " ".join(str(text).split())[:240]
    if not clean_text:
        raise ValueError("Speech text is empty")

    # Keep delivery guidance short and consistent; the child-facing words remain verbatim.
    tts_prompt = (
        "Speak the following words in a gentle, warm, reassuring and friendly voice. "
        "Use clear English, a moderate pace, and natural pauses. "
        "Do not add or omit words. Text to speak: " + clean_text
    )

    client = genai.Client(api_key=GEMINI_API_KEY)
    response = await asyncio.to_thread(
        client.models.generate_content,
        model=SARA_TTS_MODEL,
        contents=tts_prompt,
        config=types.GenerateContentConfig(
            response_modalities=["AUDIO"],
            speech_config=types.SpeechConfig(
                voice_config=types.VoiceConfig(
                    prebuilt_voice_config=types.PrebuiltVoiceConfig(
                        voice_name=SARA_TTS_VOICE
                    )
                )
            ),
        ),
    )

    audio_bytes = None
    for candidate in (getattr(response, "candidates", None) or []):
        content = getattr(candidate, "content", None)
        for part in (getattr(content, "parts", None) or []):
            inline_data = getattr(part, "inline_data", None)
            data = getattr(inline_data, "data", None) if inline_data else None
            if data:
                audio_bytes = data.encode("latin1") if isinstance(data, str) else bytes(data)
                break
        if audio_bytes:
            break

    if not audio_bytes:
        raise RuntimeError("Gemini TTS returned no audio data")

    # Gemini 3.8 Flash TTS normally returns a complete WAV file. If the API
    # returns raw 24 kHz mono PCM instead, wrap it in a WAV header.
    if audio_bytes[:4] == b"RIFF" and audio_bytes[8:12] == b"WAVE":
        return audio_bytes

    wav_buffer = io.BytesIO()
    with wave.open(wav_buffer, "wb") as wav_file:
        wav_file.setnchannels(1)
        wav_file.setsampwidth(2)
        wav_file.setframerate(24000)
        wav_file.writeframes(audio_bytes)
    return wav_buffer.getvalue()


async def understand_audio(wav_bytes: bytes, history: list[tuple[str, str]] | None = None):
    """Transcribe and respond to one short WAV recording using Gemini audio input."""
    fallback_text = "I couldn't hear that clearly. Please try saying it again."
    if not GEMINI_API_KEY or genai is None or types is None:
        return "", fallback_text, TRACKS["retry"], "fallback"
    try:
        # Reject malformed or oversized uploads before sending them to the model.
        if len(wav_bytes) < 1000 or len(wav_bytes) > 140000:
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
Choose one local MP3 track: 1 welcome, 2 reminder, 3 celebration,
5 water, 6 study, 7 encouragement, 8 retry, 32 SOS.
__HISTORY__Return ONLY JSON in this exact shape:
{"transcript":"what the child said","reply":"Sara's short answer","track":7}
If speech is unclear, transcript should be "" and use track 8."""
        hist = ""
        if history:
            hist = "Recent conversation (oldest first, for follow-up questions only):\n" + "\n".join(
                f"Child: {c}\nSara: {r}" for c, r in history) + "\n"
        prompt = prompt.replace("__HISTORY__", hist)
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
        if track not in set(range(1, 9)) | {32}:
            track = TRACKS["retry"]
        return transcript, reply or fallback_text, track, "gemini_audio"
    except Exception as exc:
        log.warning("Gemini audio request failed: %s", type(exc).__name__)
        return "", fallback_text, TRACKS["retry"], "audio_error"



async def handle_child_transcript(device_id: str, transcript: str, audio_reply: str = "", audio_track: int = 0):
    """Route an intentional child utterance to chat, learning, or a voluntary mood check-in."""
    clean = " ".join(str(transcript or "").lower().strip().split())[:300]
    settings = companion_settings(device_id)
    mood_match = re.search(r"(?:mood check[ -]?in|check[ -]?in|i feel)\s+(happy|sad|tired|worried|angry)\b", clean)
    if mood_match:
        mood = mood_match.group(1)
        if not settings["mood_enabled"]:
            return "Mood check-ins are paused by your parent. You can talk to a trusted grown-up anytime.", TRACKS["retry"], "parent_control"
        with db() as con:
            con.execute("INSERT INTO mood_checkins(device_id,mood,created_at) VALUES(?,?,?)",
                        (device_id, mood, datetime.now(timezone.utc).isoformat()))
            con.commit()
        responses = {
            "happy": "I am glad you are feeling happy! Would you like to learn or play?",
            "sad": "I am sorry you feel sad. Would you like to talk to a trusted grown-up?",
            "tired": "It is okay to feel tired. Tell a grown-up if you need a rest.",
            "worried": "You are not alone. Please share your worry with a trusted grown-up.",
            "angry": "Big feelings happen. Take a slow breath and talk to a trusted grown-up.",
        }
        log_event(device_id, "mood_checkin", mood)
        return responses[mood], TRACKS["encouragement"], "mood_checkin"

    learning_intents = [
        (("maths", "math", "counting", "addition", "subtraction"), "maths"),
        (("english", "spelling", "phonics", "words"), "english"),
        (("general knowledge", "science fact", "learn about animals"), "general_knowledge"),
        (("story", "tell me a story", "bedtime story"), "story"),
        (("quiz", "quiz me", "ask me a question"), "quiz"),
    ]
    selected_activity = None
    if any(x in clean for x in ("learn", "lesson", "teach me", "quiz", "story")):
        for terms, activity in learning_intents:
            if any(term in clean for term in terms):
                selected_activity = activity
                break
        if not selected_activity and "quiz" in clean:
            selected_activity = "quiz"
    if selected_activity:
        if not settings["learning_enabled"]:
            return "Learning time is paused by your parent. We can try again later.", TRACKS["retry"], "parent_control"
        level = "challenge" if "challenge" in clean else ("medium" if "medium" in clean else "easy")
        reply, track, mode = await make_learning_reply(selected_activity, level, clean)
        with db() as con:
            con.execute("INSERT INTO learning_activity(device_id,activity,level,outcome,created_at) VALUES(?,?,?,'started',?)",
                        (device_id, selected_activity, level, datetime.now(timezone.utc).isoformat()))
            con.commit()
        return reply, track, mode

    if not settings["conversation_enabled"]:
        return "Your parent has paused chat time. We can try again later.", TRACKS["retry"], "parent_control"
    if audio_reply:
        reply, track, mode = audio_reply, (audio_track or TRACKS["encouragement"]), "gemini_audio"
    else:
        reply, track, mode = await make_ai_reply(transcript or "Hello Sara")
    # Never persist the raw transcript or recording.
    log_event(device_id, "companion_chat", f"response_mode={mode}")
    return reply, track, mode

# ---------------------------------------------------------------------------
# Spoken replies: Gemini TTS -> 16 kHz mono PCM -> paced binary WebSocket frames -> I2S amp on the wearable
# ---------------------------------------------------------------------------
TTS_RATE = 16000
SPEECH_CHUNK = 2048                     # 64 ms of 16 kHz mono 16-bit audio
SPEECH_LEAD_S = 0.25
SPEECH_MAX_SECONDS = 20
NO_SPEECH_SOURCES = {"sos_ack"}         # SOS audio is always the local MP3
device_caps: dict[str, dict[str, Any]] = {}
speech_tasks: dict[str, "asyncio.Task"] = {}
speech_cache: dict[str, bytes] = {}
# Short in-memory conversation context. Never written to the database or logs; expires after 10 minutes.
convo_memory: dict[str, list[tuple[float, str, str]]] = {}


def convo_get(device_id: str) -> list[tuple[str, str]]:
    cutoff = time.time() - 600
    items = [x for x in convo_memory.get(device_id, []) if x[0] >= cutoff][-3:]
    convo_memory[device_id] = items
    return [(c, r) for _, c, r in items]


def convo_add(device_id: str, child: str, reply: str):
    convo_memory.setdefault(device_id, []).append((time.time(), child[:200], reply[:240]))
    convo_memory[device_id] = convo_memory[device_id][-3:]


def wav_to_pcm16k(wav_bytes: bytes) -> bytes:
    """Any PCM16 WAV -> mono 16 kHz signed 16-bit little-endian (pure Python; no audioop/numpy)."""
    with wave.open(io.BytesIO(wav_bytes), "rb") as w:
        channels, width, rate = w.getnchannels(), w.getsampwidth(), w.getframerate()
        raw = w.readframes(w.getnframes())
    if width != 2:
        raise ValueError("Only 16-bit WAV is supported")
    a = array("h")
    a.frombytes(raw[: len(raw) - (len(raw) % 2)])
    if sys.byteorder == "big":
        a.byteswap()
    if channels > 1:
        a = array("h", a[0::channels])
    n = len(a)
    if n == 0:
        raise ValueError("Empty audio")
    if rate != TTS_RATE:
        out_len = int(n * TTS_RATE / rate)
        step = rate / TTS_RATE
        out = array("h", bytes(out_len * 2))
        for i in range(out_len):
            pos = i * step
            i0 = int(pos)
            i1 = i0 + 1 if i0 + 1 < n else i0
            out[i] = int(a[i0] + (a[i1] - a[i0]) * (pos - i0))
        a = out
    lead = array("h", bytes(int(TTS_RATE * 0.08) * 2))      # 80 ms of silence avoids a start pop
    a = lead + a
    if len(a) > TTS_RATE * SPEECH_MAX_SECONDS:
        a = a[: TTS_RATE * SPEECH_MAX_SECONDS]
    if sys.byteorder == "big":
        a.byteswap()
    return a.tobytes()


async def tts_pcm(text: str) -> bytes:
    key = " ".join(str(text).split())[:240]
    if key in speech_cache:
        return speech_cache[key]
    wav = await generate_sara_speech(key)
    pcm = await asyncio.to_thread(wav_to_pcm16k, wav)
    if len(speech_cache) >= 40:
        speech_cache.pop(next(iter(speech_cache)))
    speech_cache[key] = pcm
    return pcm


async def _speak(device_id: str, reply: str, track: int, source: str, extra: dict, previous):
    if previous is not None:
        try:
            await previous
        except BaseException:
            pass
    ws = None
    started = False
    try:
        pcm = await tts_pcm(reply)
        async with client_lock:
            ws = clients.get(device_id)
        if ws is None:
            raise RuntimeError("device offline")
        await ws.send_json({"type": "audio_start", "sample_rate": TTS_RATE, "bytes": len(pcm),
                            "text": reply[:240], "source": source, **extra})
        started = True
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        bytes_per_s = TTS_RATE * 2
        sent = 0
        while sent < len(pcm):
            chunk = pcm[sent: sent + SPEECH_CHUNK]
            delay = (t0 + sent / bytes_per_s - SPEECH_LEAD_S) - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            await ws.send_bytes(chunk)
            sent += len(chunk)
        await ws.send_json({"type": "audio_end"})
        log_event(device_id, "voice_reply", f"streamed {len(pcm)} bytes")
    except asyncio.CancelledError:
        if started and ws is not None:
            try:
                await ws.send_json({"type": "audio_stop"})
            except Exception:
                pass
        raise
    except Exception as exc:
        log.warning("Speech streaming failed (%s); falling back to local MP3 track", type(exc).__name__)
        await _send_track_response(device_id, reply, track, source, **extra)


def start_speech(device_id: str, reply: str, track: int, source: str, extra: dict):
    prev = speech_tasks.get(device_id)
    if prev is not None and not prev.done():
        prev.cancel()
    else:
        prev = None
    speech_tasks[device_id] = asyncio.create_task(_speak(device_id, reply, track, source, extra, prev))


def cancel_speech(device_id: str):
    task = speech_tasks.get(device_id)
    if task is not None and not task.done():
        task.cancel()


async def send_voice_response(device_id: str, reply: str, track: int, source: str, **extra):
    """Speak the reply through the wearable's I2S speaker when it supports it; otherwise text + MP3 track."""
    if device_caps.get(device_id, {}).get("i2s") and source not in NO_SPEECH_SOURCES and str(reply).strip():
        async with client_lock:
            online = device_id in clients
        if online and GEMINI_API_KEY:
            start_speech(device_id, reply, track, source, extra)
            return True
    return await _send_track_response(device_id, reply, track, source, **extra)


async def _send_track_response(device_id: str, reply: str, track: int, source: str, **extra):
    """Send text and a local DFPlayer track command (fallback / offline-compatible path)."""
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
    return await deliver(device_id, payload)


async def respond_to_device_event(device_id: str, event: str, detail: str = ""):
    if event == "start":
        # START is the push-to-talk trigger; do not speak over the child's recording.
        log_event(device_id, "listening_started", detail or "Push-to-talk started")
        return
    elif event == "done":
        # DONE must complete the active scheduled routine, never play a fixed MP3.
        log_event(device_id, "done_without_active_routine", detail or "DONE pressed without an active routine")
        return
    elif event == "sos":
        reply, track, mode = "I heard you. Please go to a trusted grown-up now.", TRACKS["sos"], "safety"
    else:
        reply, track, mode = await make_ai_reply(detail or event)
    await send_voice_response(device_id, reply, track, "device_event", event=event, mode=mode)
    log_event(device_id, event, detail or reply)


schedule_dirty: set[str] = set()


def mark_schedule_dirty(device_id: str | None):
    schedule_dirty.add(device_id or DEVICE_ID)


def schedule_payload(device_id: str) -> dict[str, Any]:
    """Compact enabled-routine list the wearable caches for offline execution."""
    with db() as con:
        rows = con.execute(
            "SELECT * FROM routines WHERE enabled=1 AND COALESCE(NULLIF(device_id,''),?)=? ORDER BY at_time,id",
            (DEVICE_ID, device_id),
        ).fetchall()
    items = []
    for r in rows[:24]:
        mask = 0
        for d in json.loads(r["days"]):
            mask |= 1 << int(d)
        items.append({"id": int(r["id"]), "t": r["at_time"], "m": mask,
                      "k": int(r["track"]), "n": str(r["title"])[:20], "p": str(r["prompt"])[:60]})
    return {"type": "schedule_sync", "tz": "Asia/Kolkata", "routines": items,
            "server_epoch": int(datetime.now(timezone.utc).timestamp())}


async def push_schedule(device_id: str):
    async with client_lock:
        ws = clients.get(device_id)
    if ws:
        try:
            await ws.send_text(json.dumps(schedule_payload(device_id), ensure_ascii=False))
        except Exception:
            log.exception("Schedule sync failed")


def find_or_create_run(con, routine_id: int, device_id: str, scheduled_date: str, origin: str):
    """One occurrence per (routine_id, scheduled_date); creates it for device-originated offline runs."""
    row = con.execute(
        "SELECT * FROM routine_runs WHERE routine_id=? AND scheduled_date=? AND device_id=?",
        (routine_id, scheduled_date, device_id)).fetchone()
    if row:
        return row
    routine = con.execute("SELECT * FROM routines WHERE id=?", (routine_id,)).fetchone()
    if not routine:
        return None
    con.execute(
        """INSERT OR IGNORE INTO routine_runs
           (routine_id,device_id,scheduled_date,title,prompt,track,status,created_at,delivered_at,plays,origin)
           VALUES(?,?,?,?,?,?,'delivered',?,?,1,?)""",
        (routine_id, device_id, scheduled_date, routine["title"], routine["prompt"],
         int(routine["track"]), datetime.now(timezone.utc).isoformat(),
         datetime.now(timezone.utc).isoformat(), origin))
    con.execute("INSERT OR IGNORE INTO fired(routine_id,fire_date) VALUES(?,?)", (routine_id, scheduled_date))
    return con.execute(
        "SELECT * FROM routine_runs WHERE routine_id=? AND scheduled_date=? AND device_id=?",
        (routine_id, scheduled_date, device_id)).fetchone()


async def scheduler_loop():
    while True:
        try:
            for dev in list(schedule_dirty):
                schedule_dirty.discard(dev)
                await push_schedule(dev)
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
                target_device = (
                    routine["device_id"]
                    if "device_id" in routine.keys() and routine["device_id"]
                    else DEVICE_ID
                )
                now_utc = datetime.now(timezone.utc).isoformat()
                with db() as con:
                    fired = con.execute(
                        "INSERT OR IGNORE INTO fired(routine_id,fire_date) VALUES(?,?)",
                        (routine["id"], date_key),
                    )
                    if fired.rowcount != 1:
                        con.rollback()
                        continue
                    run = con.execute(
                        """INSERT OR IGNORE INTO routine_runs
                           (routine_id,device_id,scheduled_date,title,prompt,track,status,created_at)
                           VALUES(?,?,?,?,?,?,'due',?)""",
                        (routine["id"], target_device, date_key, routine["title"],
                         routine["prompt"], int(routine["track"]), now_utc),
                    )
                    if run.rowcount != 1:
                        con.rollback()
                        continue
                    run_id = int(run.lastrowid)
                    con.commit()

                delivered = await send_sara_action(
                    target_device, routine["prompt"], int(routine["track"]), "schedule",
                    routine_id=int(routine["id"]), run_id=run_id,
                    scheduled_date=date_key, routine_title=routine["title"],
                    status="reminder",
                )
                with db() as con:
                    con.execute(
                        """UPDATE routine_runs SET status=?, delivered_at=?
                           WHERE id=? AND status='due'""",
                        ("delivered" if delivered else "queued", now_utc if delivered else None, run_id),
                    )
                    con.commit()
                log_event(
                    target_device, "routine_due",
                    f"{routine['title']} | routine_id={routine['id']} | run_id={run_id} | IST {minute_key}",
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Scheduler error")
        await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global scheduler_task, notification_task
    init_db()
    ensure_guardian_tables()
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


app = FastAPI(title="Sara AI", version="4.4.0", lifespan=lifespan)


class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=500)
    device_id: str = DEVICE_ID


class TTSRequest(BaseModel):
    text: str = Field(min_length=1, max_length=240)


class CompanionSettingsRequest(BaseModel):
    conversation_enabled: bool = True
    learning_enabled: bool = True
    mood_enabled: bool = True


class RoutineRequest(BaseModel):
    title: str = Field(min_length=1, max_length=80)
    time: str = Field(pattern=r"^([01]\d|2[0-3]):[0-5]\d$")
    prompt: str = Field(min_length=1, max_length=240)
    track: int = Field(ge=1, le=99)
    days: list[int] = Field(default_factory=lambda: list(range(7)))
    enabled: bool = True


@app.get("/health")
def health():
    return {"status": "ok", "service": "Sara AI", "version": "4.4.0"}


@app.get("/", response_class=HTMLResponse)
def home():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "index.html")
    if not os.path.exists(path):
        return HTMLResponse("<h1>Sara AI backend is running</h1>")
    with open(path, encoding="utf-8") as f:
        return f.read()


@app.get("/parent", response_class=HTMLResponse)
def parent_home():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "parent.html")
    if not os.path.exists(path):
        raise HTTPException(404, "Parent portal page not found")
    with open(path, encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.get("/api/v1/config")
def config():
    return {
        "device_id": DEVICE_ID,
        "websocket_path": f"/ws/voice/{DEVICE_ID}",
        "ai_enabled": bool(GEMINI_API_KEY),
        "ai_provider": "Google Gemini",
        "audio_input": "8kHz mono PCM WAV over authenticated WebSocket",
        "audio_output": "DFPlayer prerecorded MP3; Gemini TTS test endpoint available for Phase 2",
        "tts_enabled": bool(GEMINI_API_KEY and genai is not None and types is not None),
        "tts_model": SARA_TTS_MODEL,
        "tts_voice": SARA_TTS_VOICE,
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
def get_routines(request: Request):
    _require_admin(request)
    with db() as con:
        rows = con.execute("SELECT * FROM routines ORDER BY at_time,id").fetchall()
    return [{
        "id": r["id"], "title": r["title"], "time": r["at_time"],
        "prompt": r["prompt"], "track": r["track"],
        "days": json.loads(r["days"]), "enabled": bool(r["enabled"]),
    } for r in rows]


@app.post("/api/v1/routines")
def create_routine(req: RoutineRequest, request: Request):
    _require_admin(request)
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
    mark_schedule_dirty(None)
    return {"ok": True, "id": routine_id}


@app.put("/api/v1/routines/{routine_id}")
def update_routine(routine_id: int, req: RoutineRequest, request: Request):
    _require_admin(request)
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
    mark_schedule_dirty(None)
    return {"ok": True}


@app.delete("/api/v1/routines/{routine_id}")
def delete_routine(routine_id: int, request: Request):
    _require_admin(request)
    with db() as con:
        cur = con.execute("DELETE FROM routines WHERE id=?", (routine_id,))
        con.commit()
    if cur.rowcount == 0:
        raise HTTPException(404, "Routine not found")
    mark_schedule_dirty(None)
    return {"ok": True}


@app.get("/api/v1/events")
def get_events(request: Request, limit: int = 30):
    _require_admin(request)
    limit = max(1, min(limit, 100))
    with db() as con:
        rows = con.execute("SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    return [dict(row) for row in rows]



@app.get("/api/v1/parent/safety")
def parent_safety(request: Request):
    _require_admin(request)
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
def parent_location_history(request: Request, limit: int = 100):
    _require_admin(request)
    limit = max(1, min(limit, 500))
    with db() as con:
        rows = con.execute("SELECT latitude,longitude,satellites,gps_time,updated_at FROM location_history WHERE device_id=? ORDER BY id DESC LIMIT ?", (DEVICE_ID, limit)).fetchall()
    return [dict(r) for r in rows]


@app.post("/api/v1/parent/notifications/test")
async def parent_notification_test(request: Request):
    _require_admin(request)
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



@app.get("/api/v1/parent/devices/{device_id}/companion/settings")
def parent_companion_settings(device_id: str, request: Request):
    _parent_owns(request, device_id)
    return companion_settings(device_id)


@app.put("/api/v1/parent/devices/{device_id}/companion/settings")
def parent_update_companion_settings(device_id: str, req: CompanionSettingsRequest, request: Request):
    _parent_owns(request, device_id)
    now = datetime.now(timezone.utc).isoformat()
    with db() as con:
        con.execute("""INSERT INTO companion_settings(device_id,conversation_enabled,learning_enabled,mood_enabled,updated_at)
            VALUES(?,?,?,?,?) ON CONFLICT(device_id) DO UPDATE SET
            conversation_enabled=excluded.conversation_enabled,
            learning_enabled=excluded.learning_enabled,
            mood_enabled=excluded.mood_enabled, updated_at=excluded.updated_at""",
            (device_id, int(req.conversation_enabled), int(req.learning_enabled), int(req.mood_enabled), now))
        con.commit()
    return companion_settings(device_id)


@app.get("/api/v1/parent/devices/{device_id}/companion/moods")
def parent_companion_moods(device_id: str, request: Request, limit: int = 30):
    _parent_owns(request, device_id)
    with db() as con:
        rows = con.execute("SELECT mood,created_at FROM mood_checkins WHERE device_id=? ORDER BY id DESC LIMIT ?",
                           (device_id, max(1, min(limit, 100)))).fetchall()
    return [dict(r) for r in rows]


@app.get("/api/v1/parent/devices/{device_id}/companion/learning")
def parent_companion_learning(device_id: str, request: Request, limit: int = 30):
    _parent_owns(request, device_id)
    with db() as con:
        rows = con.execute("SELECT activity,level,outcome,created_at FROM learning_activity WHERE device_id=? ORDER BY id DESC LIMIT ?",
                           (device_id, max(1, min(limit, 100)))).fetchall()
    return [dict(r) for r in rows]


@app.post("/api/v1/companion/learning")
async def companion_learning(req: dict, x_device_token: str | None = Header(default=None)):
    if not DEVICE_AUTH_TOKEN or not x_device_token or not secrets.compare_digest(x_device_token, DEVICE_AUTH_TOKEN):
        raise HTTPException(401, "Device authorization required")
    device_id = str(req.get("device_id") or DEVICE_ID)[:100]
    settings = companion_settings(device_id)
    if not settings["learning_enabled"]:
        raise HTTPException(403, "Learning assistant is disabled by the parent")
    activity = str(req.get("activity", "quiz")).lower()
    level = str(req.get("level", "easy")).lower()
    if activity not in LEARNING_ACTIVITIES or level not in LEARNING_LEVELS:
        raise HTTPException(400, "Unsupported learning activity or level")
    reply, track, mode = await make_learning_reply(activity, level, str(req.get("question", "")))
    delivered = await send_voice_response(device_id, reply, track, "learning", activity=activity, level=level, mode=mode)
    with db() as con:
        con.execute("INSERT INTO learning_activity(device_id,activity,level,outcome,created_at) VALUES(?,?,?,'started',?)",
                    (device_id, activity, level, datetime.now(timezone.utc).isoformat()))
        con.commit()
    return {"reply": reply, "track": track, "mode": mode, "device_connected": delivered}


@app.post("/api/v1/chat")
async def chat(req: ChatRequest):
    reply, track, mode = await make_ai_reply(req.message)
    delivered = await send_voice_response(req.device_id, reply, track, "dashboard_chat", mode=mode)
    log_event(req.device_id, "dashboard_chat", req.message)
    return {
        "device_id": req.device_id, "reply": reply, "track": track, "mode": mode,
        "device_command_queued_or_sent": True, "device_connected": delivered,
    }


@app.post("/api/v1/tts/test")
async def test_sara_tts(
    req: TTSRequest,
    request: Request,
):
    """Phase 2 test: return Gemini-generated speech as WAV for PC playback."""
    _require_admin(request)
    try:
        audio = await generate_sara_speech(req.text)
        return StreamingResponse(
            io.BytesIO(audio),
            media_type="audio/wav",
            headers={"Content-Disposition": 'inline; filename="sara_test.wav"'},
        )
    except HTTPException:
        raise
    except Exception as exc:
        log.exception("Sara TTS generation failed")
        raise HTTPException(
            status_code=502,
            detail=f"TTS generation failed: {type(exc).__name__}",
        ) from exc




# ---------------------------------------------------------------------------
# SARA GUARDIAN parent accounts, admin pairing and portal API compatibility
# ---------------------------------------------------------------------------
ADMIN_COOKIE = "sara_admin_session"
PARENT_COOKIE = "sara_parent_session"
SESSION_TTL_SECONDS = 60 * 60 * 24 * 7


def ensure_guardian_tables():
    with db() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS guardian_parents (
            id INTEGER PRIMARY KEY AUTOINCREMENT, username TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL, display_name TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS guardian_sessions (
            token_hash TEXT PRIMARY KEY, role TEXT NOT NULL, parent_id INTEGER,
            expires_at TEXT NOT NULL, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS guardian_devices (
            device_id TEXT PRIMARY KEY, parent_id INTEGER, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS guardian_pairing_codes (
            code_hash TEXT PRIMARY KEY, device_id TEXT NOT NULL, expires_at TEXT NOT NULL,
            used_at TEXT, created_at TEXT NOT NULL)""")
        con.execute("""CREATE TABLE IF NOT EXISTS device_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT NOT NULL,
            level TEXT NOT NULL DEFAULT 'INFO', message TEXT NOT NULL, created_at TEXT NOT NULL)""")
        con.commit()


def _utcnow():
    return datetime.now(timezone.utc)


def _hash_secret(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _password_hash(password: str, salt: bytes | None = None) -> str:
    salt = salt or secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 210000)
    return salt.hex() + "$" + digest.hex()


def _password_ok(password: str, stored: str) -> bool:
    try:
        salt_hex, digest_hex = stored.split("$", 1)
        check = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), 210000)
        return secrets.compare_digest(check.hex(), digest_hex)
    except Exception:
        return False


def _new_session(role: str, parent_id: int | None = None) -> str:
    raw = secrets.token_urlsafe(36)
    now = _utcnow()
    with db() as con:
        con.execute("INSERT INTO guardian_sessions(token_hash,role,parent_id,expires_at,created_at) VALUES(?,?,?,?,?)",
                    (_hash_secret(raw), role, parent_id,
                     (now + __import__("datetime").timedelta(seconds=SESSION_TTL_SECONDS)).isoformat(),
                     now.isoformat()))
        con.commit()
    return raw


def _session(request: Request, role: str | None = None):
    if role == "admin":
        raw = request.cookies.get(ADMIN_COOKIE)
    elif role == "parent":
        raw = request.cookies.get(PARENT_COOKIE)
    else:
        raw = request.cookies.get(ADMIN_COOKIE) or request.cookies.get(PARENT_COOKIE)
    if not raw:
        return None
    with db() as con:
        row = con.execute("SELECT * FROM guardian_sessions WHERE token_hash=?", (_hash_secret(raw),)).fetchone()
    if not row or datetime.fromisoformat(row["expires_at"]) <= _utcnow():
        return None
    if role and row["role"] != role:
        return None
    return row


def _require_admin(request: Request):
    if not _session(request, "admin"):
        raise HTTPException(401, "Admin session required")


def _require_parent_account(request: Request):
    row = _session(request, "parent")
    if not row:
        raise HTTPException(401, "Parent session required")
    return row


def _set_cookie(response: Response, name: str, token: str):
    response.set_cookie(name, token, max_age=SESSION_TTL_SECONDS, httponly=True,
                        secure=True, samesite="lax", path="/")


@app.on_event("startup")
def guardian_db_startup():
    ensure_guardian_tables()


@app.post("/api/v1/parent/login")
def admin_parent_login(payload: dict, response: Response):
    token = str(payload.get("token", ""))
    if not PARENT_DASHBOARD_TOKEN:
        raise HTTPException(503, "PARENT_DASHBOARD_TOKEN is not configured on Render")
    if not secrets.compare_digest(token, PARENT_DASHBOARD_TOKEN):
        raise HTTPException(401, "Invalid admin master token")
    raw = _new_session("admin")
    _set_cookie(response, ADMIN_COOKIE, raw)
    return {"ok": True, "authenticated": True}


@app.get("/api/v1/parent/session")
def admin_parent_session(request: Request):
    row = _session(request, "admin")
    if row:
        return {"authenticated": True}
    return {"authenticated": False, "reason": "Admin session required"}


@app.post("/api/v1/parent/logout")
def admin_parent_logout(response: Response, request: Request):
    raw = request.cookies.get(ADMIN_COOKIE)
    if raw:
        with db() as con:
            con.execute("DELETE FROM guardian_sessions WHERE token_hash=?", (_hash_secret(raw),))
            con.commit()
    response.delete_cookie(ADMIN_COOKIE, path="/")
    return {"ok": True}


@app.post("/api/v1/parent/register")
def parent_register(payload: dict):
    username = str(payload.get("username", "")).strip().lower()
    password = str(payload.get("password", ""))
    display_name = str(payload.get("display_name", "")).strip()[:100]
    if not re.fullmatch(r"[a-z0-9_.-]{3,40}", username):
        raise HTTPException(400, "Username must be 3–40 characters (letters, numbers, dot, underscore or hyphen)")
    if len(password) < 8 or len(password) > 128:
        raise HTTPException(400, "Password must be 8–128 characters")
    try:
        with db() as con:
            con.execute("INSERT INTO guardian_parents(username,password_hash,display_name,created_at) VALUES(?,?,?,?)",
                        (username, _password_hash(password), display_name, _utcnow().isoformat()))
            con.commit()
    except sqlite3.IntegrityError:
        raise HTTPException(409, "That username is already registered")
    return {"ok": True}


@app.post("/api/v1/parent/account/login")
def parent_account_login(payload: dict, response: Response):
    username = str(payload.get("username", "")).strip().lower()
    password = str(payload.get("password", ""))
    with db() as con:
        parent = con.execute("SELECT * FROM guardian_parents WHERE username=?", (username,)).fetchone()
    if not parent or not _password_ok(password, parent["password_hash"]):
        raise HTTPException(401, "Incorrect username or password")
    raw = _new_session("parent", int(parent["id"]))
    _set_cookie(response, PARENT_COOKIE, raw)
    return {"ok": True}


@app.get("/api/v1/parent/account/session")
def parent_account_session(request: Request):
    row = _session(request, "parent")
    if not row:
        return {"authenticated": False}
    with db() as con:
        p = con.execute("SELECT username,display_name FROM guardian_parents WHERE id=?", (row["parent_id"],)).fetchone()
    if not p:
        return {"authenticated": False}
    return {"authenticated": True, "username": p["username"], "display_name": p["display_name"]}


@app.post("/api/v1/parent/account/logout")
def parent_account_logout(response: Response, request: Request):
    raw = request.cookies.get(PARENT_COOKIE)
    if raw:
        with db() as con:
            con.execute("DELETE FROM guardian_sessions WHERE token_hash=?", (_hash_secret(raw),))
            con.commit()
    response.delete_cookie(PARENT_COOKIE, path="/")
    return {"ok": True}


@app.post("/api/v1/admin/pairing-codes")
def admin_create_pairing_code(request: Request, device_id: str):
    _require_admin(request)
    device_id = device_id.strip()[:100]
    if not device_id:
        raise HTTPException(400, "device_id is required")
    code = secrets.token_hex(3).upper()
    now = _utcnow()
    expires = now + __import__("datetime").timedelta(minutes=30)
    with db() as con:
        con.execute("INSERT INTO guardian_devices(device_id,created_at) VALUES(?,?) ON CONFLICT(device_id) DO NOTHING",
                    (device_id, now.isoformat()))
        con.execute("INSERT INTO guardian_pairing_codes(code_hash,device_id,expires_at,created_at) VALUES(?,?,?,?)",
                    (_hash_secret(code), device_id, expires.isoformat(), now.isoformat()))
        con.commit()
    return {"device_id": device_id, "pairing_code": code, "expires_at": expires.isoformat()}


@app.get("/api/v1/admin/parents")
def admin_list_parents(request: Request):
    _require_admin(request)
    with db() as con:
        rows = con.execute("""SELECT p.id,p.username,p.display_name,p.created_at,
            COUNT(d.device_id) AS device_count FROM guardian_parents p
            LEFT JOIN guardian_devices d ON d.parent_id=p.id GROUP BY p.id ORDER BY p.id DESC""").fetchall()
    return [dict(r) for r in rows]


@app.get("/api/v1/admin/overview")
def admin_overview(request: Request):
    _require_admin(request)
    with db() as con:
        rows = con.execute("""SELECT d.device_id,d.parent_id,p.username AS owner_username,d.created_at
            FROM guardian_devices d LEFT JOIN guardian_parents p ON p.id=d.parent_id ORDER BY d.created_at DESC""").fetchall()
    result = []
    for r in rows:
        loc = current_location(r["device_id"])
        with db() as con:
            count = con.execute("SELECT COUNT(*) FROM sos_alerts WHERE device_id=?", (r["device_id"],)).fetchone()[0]
        result.append({"device_id": r["device_id"], "owner_username": r["owner_username"],
                       "connected": r["device_id"] in clients, "sos_count": count, "location": loc})
    if not result:
        result.append({"device_id": DEVICE_ID, "owner_username": None, "connected": DEVICE_ID in clients,
                       "sos_count": 0, "location": current_location(DEVICE_ID)})
    return result


@app.get("/api/v1/admin/devices/{device_id}/location")
def admin_device_location(device_id: str, request: Request):
    _require_admin(request)
    return current_location(device_id)


@app.post("/api/v1/parent/devices/pair")
def parent_pair_device(payload: dict, request: Request):
    parent = _require_parent_account(request)
    code = str(payload.get("pairing_code", "")).strip().upper()
    if not code:
        raise HTTPException(400, "Pairing code is required")
    with db() as con:
        row = con.execute("SELECT * FROM guardian_pairing_codes WHERE code_hash=?", (_hash_secret(code),)).fetchone()
        if not row or row["used_at"] or datetime.fromisoformat(row["expires_at"]) <= _utcnow():
            raise HTTPException(400, "Pairing code is invalid, expired or already used")
        con.execute("UPDATE guardian_pairing_codes SET used_at=? WHERE code_hash=?", (_utcnow().isoformat(), _hash_secret(code)))
        con.execute("UPDATE guardian_devices SET parent_id=? WHERE device_id=?", (parent["parent_id"], row["device_id"]))
        con.commit()
    return {"ok": True, "device_id": row["device_id"], "message": "Wearable linked successfully."}


@app.get("/api/v1/parent/devices")
def parent_devices(request: Request):
    parent = _require_parent_account(request)
    with db() as con:
        rows = con.execute("SELECT device_id FROM guardian_devices WHERE parent_id=? ORDER BY created_at DESC",
                           (parent["parent_id"],)).fetchall()
    result=[]
    for r in rows:
        did=r["device_id"]
        with db() as con:
            last=con.execute("SELECT created_at FROM events WHERE device_id=? ORDER BY id DESC LIMIT 1",(did,)).fetchone()
            sos=con.execute("SELECT COUNT(*) FROM sos_alerts WHERE device_id=?",(did,)).fetchone()[0]
        result.append({"device_id":did,"connected":did in clients,"last_seen":last["created_at"] if last else None,"sos_count":sos})
    return result


def _parent_owns(request: Request, device_id: str):
    parent=_require_parent_account(request)
    with db() as con:
        row=con.execute("SELECT 1 FROM guardian_devices WHERE device_id=? AND parent_id=?",(device_id,parent["parent_id"])).fetchone()
    if not row: raise HTTPException(403,"This wearable is not linked to your parent account")


@app.get("/api/v1/parent/devices/{device_id}/location")
def parent_device_location(device_id: str, request: Request):
    _parent_owns(request,device_id)
    return current_location(device_id)


@app.get("/api/v1/parent/devices/{device_id}/sos")
def parent_device_sos(device_id: str, request: Request, limit: int = 30):
    _parent_owns(request,device_id)
    with db() as con:
        rows=con.execute("SELECT detail,created_at,location_is_last_known FROM sos_alerts WHERE device_id=? ORDER BY created_at DESC LIMIT ?",
                         (device_id,max(1,min(limit,100)))).fetchall()
    return [dict(r) for r in rows]


@app.get("/api/v1/parent/devices/{device_id}/activity")
def parent_device_activity(device_id: str, request: Request, limit: int = 60):
    _parent_owns(request,device_id)
    with db() as con:
        rows=con.execute("SELECT event,detail,created_at FROM events WHERE device_id=? ORDER BY id DESC LIMIT ?",
                         (device_id,max(1,min(limit,200)))).fetchall()
    return [dict(r) for r in rows]


@app.get("/api/v1/parent/devices/{device_id}/routine-runs")
def parent_device_routine_runs(device_id: str, request: Request, limit: int = 50):
    _parent_owns(request, device_id)
    with db() as con:
        rows = con.execute(
            """SELECT id AS run_id,routine_id,scheduled_date,title,track,status,
                      created_at,delivered_at,completed_at,plays,completed_offline,origin
               FROM routine_runs WHERE device_id=?
               ORDER BY scheduled_date DESC,id DESC LIMIT ?""",
            (device_id, max(1, min(limit, 100))),
        ).fetchall()
    return [dict(row) for row in rows]


# Parent-owned routine manager. Every routine is scoped to a wearable linked to that parent.
class ParentRoutineRequest(BaseModel):
    title: str = Field(min_length=1, max_length=80)
    time: str = Field(pattern=r"^([01]\d|2[0-3]):[0-5]\d$")
    prompt: str = Field(min_length=1, max_length=240)
    track: int = Field(default=2, ge=1, le=99)
    days: list[int] = Field(default_factory=lambda: list(range(7)))
    enabled: bool = True


def _validate_parent_routine(req: ParentRoutineRequest):
    if not req.days or any(day not in range(7) for day in req.days):
        raise HTTPException(400, "Select at least one valid weekday (0=Monday through 6=Sunday)")
    if not req.title.strip() or not req.prompt.strip():
        raise HTTPException(400, "Routine title and reminder message are required")


def _parent_routine_device(request: Request, device_id: str):
    _parent_owns(request, device_id)
    return device_id


def _routine_json(row):
    return {"id": row["id"], "device_id": row["device_id"], "title": row["title"],
            "time": row["at_time"], "prompt": row["prompt"], "track": row["track"],
            "days": json.loads(row["days"]), "enabled": bool(row["enabled"]),
            "created_at": row["created_at"]}


@app.get("/api/v1/parent/devices/{device_id}/routines")
def parent_list_routines(device_id: str, request: Request):
    _parent_routine_device(request, device_id)
    with db() as con:
        rows = con.execute("SELECT * FROM routines WHERE parent_id=? AND device_id=? ORDER BY at_time,id",
                           (_require_parent_account(request)["parent_id"], device_id)).fetchall()
    return [_routine_json(row) for row in rows]


@app.post("/api/v1/parent/devices/{device_id}/routines")
def parent_create_routine(device_id: str, req: ParentRoutineRequest, request: Request):
    _parent_routine_device(request, device_id)
    _validate_parent_routine(req)
    parent_id = _require_parent_account(request)["parent_id"]
    with db() as con:
        cur = con.execute("""INSERT INTO routines(title,at_time,prompt,track,days,enabled,created_at,parent_id,device_id)
            VALUES(?,?,?,?,?,?,?,?,?)""",
            (req.title.strip(), req.time, req.prompt.strip(), req.track, json.dumps(sorted(set(req.days))),
             int(req.enabled), _utcnow().isoformat(), parent_id, device_id))
        con.commit()
        row = con.execute("SELECT * FROM routines WHERE id=?", (cur.lastrowid,)).fetchone()
    mark_schedule_dirty(device_id)
    return {"ok": True, "routine": _routine_json(row)}


@app.post("/api/v1/parent/devices/{device_id}/routines/bulk")
def parent_bulk_create_routines(device_id: str, payload: dict, request: Request):
    _parent_routine_device(request, device_id)
    parent_id = _require_parent_account(request)["parent_id"]
    raw_items = payload.get("routines")
    if not isinstance(raw_items, list) or not raw_items or len(raw_items) > 50:
        raise HTTPException(400, "Provide between 1 and 50 routines")
    try:
        items = [ParentRoutineRequest(**item) for item in raw_items]
    except Exception as exc:
        raise HTTPException(422, f"Invalid routine data: {str(exc)[:300]}")
    for item in items:
        _validate_parent_routine(item)
    created = []
    with db() as con:
        for item in items:
            cur = con.execute("""INSERT INTO routines(title,at_time,prompt,track,days,enabled,created_at,parent_id,device_id)
                VALUES(?,?,?,?,?,?,?,?,?)""",
                (item.title.strip(), item.time, item.prompt.strip(), item.track, json.dumps(sorted(set(item.days))),
                 int(item.enabled), _utcnow().isoformat(), parent_id, device_id))
            created.append(cur.lastrowid)
        con.commit()
        rows = con.execute("SELECT * FROM routines WHERE id IN (" + ",".join("?" for _ in created) + ") ORDER BY at_time,id", created).fetchall()
    mark_schedule_dirty(device_id)
    return {"ok": True, "created_count": len(rows), "routines": [_routine_json(row) for row in rows]}


@app.put("/api/v1/parent/devices/{device_id}/routines/{routine_id}")
def parent_update_routine(device_id: str, routine_id: int, req: ParentRoutineRequest, request: Request):
    _parent_routine_device(request, device_id)
    _validate_parent_routine(req)
    parent_id = _require_parent_account(request)["parent_id"]
    with db() as con:
        cur = con.execute("""UPDATE routines SET title=?,at_time=?,prompt=?,track=?,days=?,enabled=?
            WHERE id=? AND parent_id=? AND device_id=?""",
            (req.title.strip(), req.time, req.prompt.strip(), req.track, json.dumps(sorted(set(req.days))),
             int(req.enabled), routine_id, parent_id, device_id))
        con.commit()
        row = con.execute("SELECT * FROM routines WHERE id=? AND parent_id=? AND device_id=?",
                          (routine_id, parent_id, device_id)).fetchone()
    if not cur.rowcount or not row:
        raise HTTPException(404, "Routine not found")
    mark_schedule_dirty(device_id)
    return {"ok": True, "routine": _routine_json(row)}


@app.delete("/api/v1/parent/devices/{device_id}/routines/{routine_id}")
def parent_delete_routine(device_id: str, routine_id: int, request: Request):
    _parent_routine_device(request, device_id)
    parent_id = _require_parent_account(request)["parent_id"]
    with db() as con:
        cur = con.execute("DELETE FROM routines WHERE id=? AND parent_id=? AND device_id=?",
                          (routine_id, parent_id, device_id))
        con.execute("DELETE FROM fired WHERE routine_id=?", (routine_id,))
        con.commit()
    if not cur.rowcount:
        raise HTTPException(404, "Routine not found")
    mark_schedule_dirty(device_id)
    return {"ok": True}


@app.get("/api/v1/device-logs")
def device_logs(limit: int = 100, x_parent_token: str | None = Header(default=None)):
    require_parent(x_parent_token)
    with db() as con:
        rows=con.execute("SELECT level,message,created_at FROM device_logs ORDER BY id DESC LIMIT ?",
                         (max(1,min(limit,500)),)).fetchall()
    return [dict(r) for r in rows]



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
    device_caps[device_id] = {"i2s": str(auth_data.get("audio", "")) == "i2s"}
    log_event(device_id, "device_online",
              "Authenticated WebSocket connected" + (" (spoken replies)" if device_caps[device_id]["i2s"] else ""))
    try:
        await ws.send_json({"type": "auth_ack", "device_id": device_id,
                            "server_epoch": int(datetime.now(timezone.utc).timestamp()),
                            "tz": "Asia/Kolkata"})
        await ws.send_text(json.dumps(schedule_payload(device_id), ensure_ascii=False))
    except Exception:
        log.exception("auth_ack failed")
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
                cancel_speech(device_id)
                transcript, fallback_text, fallback_track, audio_mode = await understand_audio(wav_bytes, convo_get(device_id))
                if transcript:
                    reply, track, mode = await handle_child_transcript(
                        device_id, transcript, audio_reply=fallback_text, audio_track=fallback_track)
                    if mode in ("gemini_audio", "gemini"):
                        convo_add(device_id, transcript, reply)
                else:
                    reply, track, mode = fallback_text, fallback_track, audio_mode
                await send_voice_response(
                    device_id, reply, track, "voice",
                    transcript=transcript, mode=mode,
                )
                if not transcript:
                    log_event(device_id, "voice_input", "No clear transcript")
                continue

            raw = packet.get("text") or ""
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = {"type": "chat", "message": raw}
            msg_type = data.get("type", "")

            if msg_type in ("device_event", "event"):
                event = str(data.get("event", "event"))[:50]
                detail = str(data.get("message", data.get("detail", "")))[:500]
                if event == "sos":
                    cancel_speech(device_id)
                    result = await create_sos_alert(device_id, data)
                    await ws.send_json({"type": "sos_ack", "event_id": str(data.get("alert_id") or ""), **result})
                    await send_voice_response(device_id, "Your SOS alert has been sent to the parent notification service. Please stay near a trusted adult.", TRACKS["sos"], "sos_ack", event="sos")
                    log_event(device_id, "sos_button", detail or "SOS button pressed")
                else:
                    await respond_to_device_event(device_id, event, detail)
            elif msg_type == "chat" or data.get("message"):
                settings = companion_settings(device_id)
                if not settings["conversation_enabled"]:
                    await send_voice_response(device_id, "Your parent has paused chat time. We can try again later.", TRACKS["retry"], "parent_control")
                else:
                    message = str(data.get("message", ""))[:300]
                    reply, track, mode = await make_ai_reply(message)
                    await send_voice_response(device_id, reply, track, "device_chat", mode=mode)
                    # Do not save raw child conversation text.
                    log_event(device_id, "device_chat", f"response_mode={mode}")
            elif msg_type == "companion_chat":
                settings = companion_settings(device_id)
                if not settings["conversation_enabled"]:
                    await send_voice_response(device_id, "Your parent has paused chat time. We can try again later.", TRACKS["retry"], "parent_control")
                else:
                    message = str(data.get("message", ""))[:300]
                    reply, track, mode = await make_ai_reply(message)
                    await send_voice_response(device_id, reply, track, "companion_chat", mode=mode)
                    # Privacy by default: do not persist the child's raw words or audio transcript.
                    log_event(device_id, "companion_chat", f"response_mode={mode}")
            elif msg_type == "offline_command":
                command = str(data.get("command", ""))[:40]
                reply, track = offline_command_reply(command)
                await send_voice_response(device_id, reply, track, "offline_command", command=command)
                log_event(device_id, "offline_command", command)
            elif msg_type == "mood_checkin":
                settings = companion_settings(device_id)
                mood = str(data.get("mood", "")).lower().strip()
                if not settings["mood_enabled"]:
                    await ws.send_json({"type": "mood_ack", "saved": False, "reason": "disabled"})
                elif mood not in MOOD_VALUES:
                    await ws.send_json({"type": "mood_ack", "saved": False, "reason": "invalid_mood"})
                else:
                    with db() as con:
                        con.execute("INSERT INTO mood_checkins(device_id,mood,created_at) VALUES(?,?,?)",
                                    (device_id, mood, datetime.now(timezone.utc).isoformat()))
                        con.commit()
                    mood_replies = {
                        "happy": "I am glad you are feeling happy! Would you like to learn or play?",
                        "sad": "I am sorry you feel sad. Would you like to talk to a trusted grown-up?",
                        "tired": "It is okay to feel tired. Tell a grown-up if you need a rest.",
                        "worried": "You are not alone. Please share your worry with a trusted grown-up.",
                        "angry": "Big feelings happen. Take a slow breath and talk to a trusted grown-up.",
                    }
                    await ws.send_json({"type": "mood_ack", "saved": True})
                    await send_voice_response(device_id, mood_replies[mood], TRACKS["encouragement"], "mood_checkin", mood=mood)
                    log_event(device_id, "mood_checkin", mood)
            elif msg_type == "learning_request":
                settings = companion_settings(device_id)
                if not settings["learning_enabled"]:
                    await send_voice_response(device_id, "Learning time is paused by your parent. We can try later.", TRACKS["retry"], "parent_control")
                else:
                    activity = str(data.get("activity", "quiz")).lower()
                    level = str(data.get("level", "easy")).lower()
                    if activity not in LEARNING_ACTIVITIES: activity = "quiz"
                    if level not in LEARNING_LEVELS: level = "easy"
                    reply, track, mode = await make_learning_reply(activity, level, str(data.get("question", "")))
                    await send_voice_response(device_id, reply, track, "learning", activity=activity, level=level, mode=mode)
                    with db() as con:
                        con.execute("INSERT INTO learning_activity(device_id,activity,level,outcome,created_at) VALUES(?,?,?,'started',?)",
                                    (device_id, activity, level, datetime.now(timezone.utc).isoformat()))
                        con.commit()
            elif msg_type == "sensor":
                if "latitude" in data or "gps_fix" in data:
                    store_location(device_id, data)
                log_event(device_id, "sensor", json.dumps(data)[:900])
            elif msg_type == "routine_received":
                run_id = int(data.get("run_id") or 0)
                routine_id = int(data.get("routine_id") or 0)
                if run_id > 0:
                    with db() as con:
                        con.execute(
                            """UPDATE routine_runs SET status='delivered',
                               delivered_at=COALESCE(delivered_at,?)
                               WHERE id=? AND routine_id=? AND device_id=?
                               AND status IN ('due','queued','delivered')""",
                            (datetime.now(timezone.utc).isoformat(), run_id, routine_id, device_id),
                        )
                        con.commit()
                await ws.send_json({"type": "routine_received_ack", "run_id": run_id})
            elif msg_type == "audio_cancel":
                cancel_speech(device_id)
            elif msg_type == "routine_played":
                rid = int(data.get("routine_id") or 0)
                sdate = str(data.get("scheduled_date") or "")[:10]
                plays = max(0, min(2, int(data.get("plays") or 0)))
                local = bool(data.get("local"))
                with db() as con:
                    row = (find_or_create_run(con, rid, device_id, sdate, "device_offline")
                           if (rid and sdate) else None)
                    if row:
                        con.execute("UPDATE routine_runs SET plays=MAX(plays,?) WHERE id=?", (plays, row["id"]))
                        con.commit()
                log_event(device_id, "routine_played", f"routine_id={rid} date={sdate} plays={plays} local={local}")
            elif msg_type == "routine_complete":
                routine_id = int(data.get("routine_id") or 0)
                run_id = int(data.get("run_id") or 0)
                event_id = str(data.get("event_id") or "")[:80]
                sched_date = str(data.get("scheduled_date") or "")[:10]
                offline_flag = bool(data.get("offline"))
                completed = False
                run_row = None
                duplicate = False
                with db() as con:
                    if event_id:
                        ins = con.execute("INSERT OR IGNORE INTO device_events(event_id,device_id,kind,created_at) VALUES(?,?,?,?)",
                                          (event_id, device_id, "routine_complete", datetime.now(timezone.utc).isoformat()))
                        duplicate = ins.rowcount != 1
                        con.commit()
                    if run_id <= 0 and routine_id > 0 and sched_date:
                        run_row = find_or_create_run(con, routine_id, device_id, sched_date, "device_offline")
                    elif run_id > 0:
                        run_row = con.execute(
                            "SELECT * FROM routine_runs WHERE id=? AND routine_id=? AND device_id=?",
                            (run_id, routine_id, device_id),
                        ).fetchone()
                    elif routine_id > 0:
                        run_row = con.execute(
                            """SELECT * FROM routine_runs
                               WHERE routine_id=? AND device_id=? AND status IN ('due','queued','delivered')
                               ORDER BY id DESC LIMIT 1""",
                            (routine_id, device_id),
                        ).fetchone()
                    if run_row:
                        if run_row["status"] != "completed":
                            con.execute(
                                """UPDATE routine_runs SET status='completed', completed_at=?, completed_offline=?
                                   WHERE id=? AND device_id=?""",
                                (datetime.now(timezone.utc).isoformat(), int(offline_flag), run_row["id"], device_id),
                            )
                            con.commit()
                        completed = True
                        title = run_row["title"]
                    else:
                        title = "Unknown or inactive routine"

                if completed:
                    log_event(
                        device_id, "routine_complete",
                        f"{title} | routine_id={routine_id} | run_id={run_row['id']}",
                    )
                    await ws.send_json({
                        "type": "routine_complete_ack",
                        "routine_id": routine_id,
                        "run_id": int(run_row["id"]),
                        "completed": True,
                        "event_id": event_id,
                        "duplicate": duplicate,
                        "message": "Routine completed. Waiting for the next scheduled routine.",
                    })
                else:
                    log_event(
                        device_id, "routine_complete_rejected",
                        f"routine_id={routine_id} | run_id={run_id}",
                    )
                    await ws.send_json({
                        "type": "routine_complete_ack",
                        "routine_id": routine_id,
                        "run_id": run_id,
                        "completed": False,
                        "event_id": event_id,
                        "message": "No matching active routine was found.",
                    })
            else:
                await ws.send_json({"type": "ack", "message": "Event received"})
    except WebSocketDisconnect:
        pass
    except Exception:
        log.exception("WebSocket error for %s", device_id)
    finally:
        cancel_speech(device_id)
        async with client_lock:
            if clients.get(device_id) is ws:
                clients.pop(device_id, None)
                device_caps.pop(device_id, None)
        log_event(device_id, "device_offline", "WebSocket disconnected")


# Ensure the additive Guardian tables exist even when FastAPI uses a custom lifespan.
ensure_guardian_tables()
