import os
import json
import sqlite3
import asyncio
import logging
import wave
import io
import secrets
import hashlib
import hmac
import base64
import uuid
import re
import struct
import httpx
import edge_tts
import miniaudio
try:
    from sara_brain_client import sara_brain_chat, sara_brain_transcribe
except ImportError:
    sara_brain_chat = None
    sara_brain_transcribe = None
import psycopg
from psycopg.rows import dict_row
from datetime import datetime, timezone, timedelta
from http.cookies import SimpleCookie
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
SARA_LIVE_MODEL = os.getenv("SARA_LIVE_MODEL", "gemini-3.8-live").strip()
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "").strip()
OPENAI_CHAT_MODEL = os.getenv("OPENAI_CHAT_MODEL", "gpt-4o-mini").strip()
OPENAI_STT_MODEL = os.getenv("OPENAI_STT_MODEL", "gpt-4o-mini-transcribe").strip()
OPENAI_TTS_MODEL = os.getenv("OPENAI_TTS_MODEL", "gpt-4o-mini-tts").strip()
OPENAI_TTS_VOICE = os.getenv("OPENAI_TTS_VOICE", "coral").strip()
KOKORO_TTS_URL = os.getenv("KOKORO_TTS_URL", "").strip()
KOKORO_TTS_API_KEY = os.getenv("KOKORO_TTS_API_KEY", "").strip()
KOKORO_TTS_MODEL = os.getenv("KOKORO_TTS_MODEL", "kokoro").strip()
KOKORO_TTS_VOICE = os.getenv("KOKORO_TTS_VOICE", "af_heart").strip()
# ESP32 VAD can send up to 12 seconds of 8 kHz, mono, signed 16-bit PCM.
# 8,000 samples/sec * 2 bytes/sample * 12 sec = 192,000 bytes.
# Keep headroom while enforcing the same cap at receive and validation stages.
MAX_VOICE_PCM_BYTES = 200_000
MAX_VOICE_WAV_BYTES = MAX_VOICE_PCM_BYTES + 44
# Keep the socket persistent while idle; apply this timeout only after audio_start.
VOICE_UPLOAD_IDLE_TIMEOUT_SECONDS = 20
VOICE_PROCESSING_TIMEOUT_SECONDS = 60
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
parent_clients: dict[str, set[WebSocket]] = {}
# Cloud-side conversational gate for VAD devices. This is an interim interaction
# gate, not an on-device acoustic wake-word model: VAD audio still reaches STT.
# The ESP32 performs the acoustic wake-word check locally. Keep the cloud transcript gate off by default,
# otherwise valid post-wake utterances (which do not contain the words "Hey Sara") are discarded.
# Set SARA_WAKE_WORD_REQUIRED=true only for firmware that does NOT perform local wake-word detection.
SARA_WAKE_WORD_REQUIRED = os.getenv("SARA_WAKE_WORD_REQUIRED", "false").strip().lower() not in {"0", "false", "no", "off"}
SARA_WAKE_SESSION_SECONDS = max(5, min(120, int(os.getenv("SARA_WAKE_SESSION_SECONDS", "25"))))
wake_sessions: dict[str, float] = {}
# Short-lived per-device conversation context; deliberately RAM-only (no child transcript persistence).
child_conversations: dict[str, dict[str, Any]] = {}
CHILD_CONTEXT_TURNS = 6
CHILD_CONTEXT_TTL_SECONDS = 600
client_lock = asyncio.Lock()
scheduler_task = None
notification_task = None
# Per-connection PCM buffers for the chunked voice transport.


async def gemini_generate_content_with_retry(
    client, *, stage: str, max_attempts: int = 3,
    initial_delay: float = 0.75, **kwargs
):
    """Retry transient Gemini failures; voice stages can use a shorter retry budget."""
    retryable_statuses = {429, 500, 502, 503, 504}
    max_attempts = max(1, min(3, int(max_attempts)))
    for attempt in range(max_attempts):
        try:
            return await asyncio.to_thread(client.models.generate_content, **kwargs)
        except Exception as exc:
            response = getattr(exc, "response", None)
            status = (getattr(exc, "status_code", None)
                      or getattr(response, "status_code", None)
                      or getattr(exc, "code", None))
            try:
                status = int(status)
            except (TypeError, ValueError):
                match = re.search(r"\b(429|500|502|503|504)\b", str(exc))
                status = int(match.group(1)) if match else None
            error_text = str(exc).lower()
            daily_quota_exhausted = status == 429 and (
                "per day limit exceeded" in error_text
                or "daily limit exceeded" in error_text
            )
            if daily_quota_exhausted or status not in retryable_statuses or attempt == max_attempts - 1:
                raise
            delay = max(0.0, float(initial_delay)) * (2 ** attempt)
            log.warning("Gemini %s transient failure: HTTP %s; retry %d/%d in %.2fs",
                        stage, status, attempt + 1, max_attempts - 1, delay)
            await asyncio.sleep(delay)


def has_tts_provider() -> bool:
    # Edge TTS is the default speech provider; no paid API key is required.
    return True


def log_openai_error(stage: str, response: httpx.Response) -> None:
    """Log safe provider error metadata without exposing credentials or user payloads."""
    try:
        error_data = response.json().get("error", {})
    except (ValueError, AttributeError):
        error_data = {}
    log.error(
        "OpenAI %s failed: HTTP %d type=%s code=%s message=%s",
        stage,
        response.status_code,
        str(error_data.get("type", "unknown"))[:80],
        str(error_data.get("code", "unknown"))[:80],
        str(error_data.get("message", "No provider message"))[:300],
    )


async def openai_post_json(path: str, payload: dict[str, Any], stage: str) -> dict[str, Any]:
    """Call the configured OpenAI-compatible JSON endpoint with bounded retries."""
    if not OPENAI_API_KEY:
        raise RuntimeError("OpenAI fallback is not configured")
    headers = {"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"}
    url = "https://api.openai.com/v1/" + path.lstrip("/")
    for attempt in range(2):
        async with httpx.AsyncClient(timeout=httpx.Timeout(60.0, connect=10.0)) as client:
            response = await client.post(url, headers=headers, json=payload)
        if response.status_code in {429, 500, 502, 503, 504} and attempt == 0:
            log.warning("OpenAI %s transient failure: HTTP %d; retrying once", stage, response.status_code)
            await asyncio.sleep(1.0)
            continue
        if response.is_error:
            log_openai_error(stage, response)
        response.raise_for_status()
        return response.json()
    raise RuntimeError(f"OpenAI {stage} failed after retry")


async def openai_transcribe_audio(wav_bytes: bytes) -> str:
    """Transcribe a validated mono WAV using the secondary provider."""
    if not OPENAI_API_KEY:
        raise RuntimeError("OpenAI transcription fallback is not configured")
    headers = {"Authorization": f"Bearer {OPENAI_API_KEY}"}
    data = {"model": OPENAI_STT_MODEL, "language": "en", "response_format": "json"}
    files = {"file": ("sara-child-voice.wav", wav_bytes, "audio/wav")}
    async with httpx.AsyncClient(timeout=httpx.Timeout(60.0, connect=10.0)) as client:
        response = await client.post(
            "https://api.openai.com/v1/audio/transcriptions",
            headers=headers, data=data, files=files,
        )
    if response.is_error:
        log_openai_error("transcription", response)
    response.raise_for_status()
    transcript = str(response.json().get("text", "")).strip()[:300]
    if not transcript:
        raise RuntimeError("OpenAI transcription returned an empty transcript")
    log.info("OpenAI transcription succeeded: chars=%d model=%s", len(transcript), OPENAI_STT_MODEL)
    return transcript


async def openai_chat_text(prompt: str, *, stage: str, max_tokens: int = 180) -> str:
    payload = {
        "model": OPENAI_CHAT_MODEL,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": 0.4,
        "max_tokens": max_tokens,
    }
    result = await openai_post_json("chat/completions", payload, stage)
    choices = result.get("choices") or []
    content = ((choices[0].get("message") or {}).get("content") if choices else "")
    text = " ".join(str(content or "").split())[:1000]
    if not text:
        raise RuntimeError("OpenAI returned an empty text response")
    return text


async def openai_speech_wav(text: str) -> bytes:
    """Generate 24 kHz mono WAV speech from the secondary provider."""
    if not OPENAI_API_KEY:
        raise RuntimeError("OpenAI TTS fallback is not configured")
    payload = {
        "model": OPENAI_TTS_MODEL,
        "voice": OPENAI_TTS_VOICE,
        "input": "Speak warmly and gently, with clear English and a moderate pace: " + text[:240],
        "response_format": "wav",
    }
    headers = {"Authorization": f"Bearer {OPENAI_API_KEY}", "Content-Type": "application/json"}
    async with httpx.AsyncClient(timeout=httpx.Timeout(90.0, connect=10.0)) as client:
        response = await client.post("https://api.openai.com/v1/audio/speech", headers=headers, json=payload)
    if response.is_error:
        log_openai_error("TTS", response)
    response.raise_for_status()
    audio = response.content
    if not (audio[:4] == b"RIFF" and audio[8:12] == b"WAVE"):
        raise RuntimeError("OpenAI TTS did not return a WAV file")
    log.info("OpenAI TTS audio generated: bytes=%d model=%s voice=%s",
             len(audio), OPENAI_TTS_MODEL, OPENAI_TTS_VOICE)
    return audio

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
            created_at TEXT NOT NULL, delivered_at TEXT, completed_at TEXT, missed_at TEXT,
            UNIQUE(routine_id, scheduled_date))""")
        run_columns = {row[1] for row in con.execute("PRAGMA table_info(routine_runs)").fetchall()}
        if "missed_at" not in run_columns:
            con.execute("ALTER TABLE routine_runs ADD COLUMN missed_at TEXT")
        con.execute("CREATE INDEX IF NOT EXISTS idx_routine_runs_device_status ON routine_runs(device_id,status)")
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
            payload = json.loads(row["payload"])
            if payload.get("type") in ("sara_text", "sara_action") and payload.get("text"):
                await ws.send_json({"type": "sara_text", "text": str(payload["text"])[:240],
                                    "source": payload.get("source", "queued")})
                if has_tts_provider():
                    await send_pcm_stream(ws, device_id, str(payload["text"])[:240], payload.get("source", "queued"))
            else:
                await ws.send_text(row["payload"])
            with db() as con:
                con.execute("DELETE FROM pending WHERE id=?", (row["id"],))
                con.commit()
        except Exception:
            log.exception("Could not send pending command")
            break



async def notify_parent(device_id: str, payload: dict[str, Any]):
    """Relay conversation updates to currently connected, authenticated parents only."""
    async with client_lock:
        sockets = list(parent_clients.get(device_id, set()))
    stale = []
    for socket in sockets:
        try:
            await socket.send_json(payload)
        except Exception:
            stale.append(socket)
    if stale:
        async with client_lock:
            active = parent_clients.get(device_id, set())
            for socket in stale:
                active.discard(socket)
            if not active:
                parent_clients.pop(device_id, None)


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
    sender_configured = bool(TWILIO_SMS_FROM if row["channel"] == "sms" else TWILIO_WHATSAPP_FROM)
    if not TWILIO_ACCOUNT_SID or not TWILIO_AUTH_TOKEN or not sender_configured:
        with db() as con:
            con.execute("UPDATE notifications SET status='waiting_config',last_error=?,updated_at=? WHERE id=?",
                         ("Configure Twilio credentials and the matching sender number", datetime.now(timezone.utc).isoformat(), notification_id))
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
            if TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN:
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


def notification_recipients(device_id: str) -> list[str]:
    """Resolve SMS recipients from the parent account linked to this device.
    PARENT_PHONE_NUMBERS remains a backwards-compatible fallback for admins.
    """
    recipients = set(PARENT_PHONE_NUMBERS)
    try:
        with db() as con:
            rows = con.execute("""SELECT p.phone_number FROM guardian_devices d
                JOIN guardian_parents p ON p.id=d.parent_id
                WHERE d.device_id=? AND p.phone_number<>''""", (device_id,)).fetchall()
        recipients.update(str(r["phone_number"]).strip() for r in rows if r["phone_number"])
    except sqlite3.Error:
        pass
    return sorted(recipients)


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
        recipients = notification_recipients(device_id)
        with db() as con:
            for recipient in recipients:
                con.execute("INSERT OR IGNORE INTO notifications(alert_id,device_id,channel,recipient,body,status,created_at,updated_at) VALUES(?,?,?,?,?,'pending',?,?)",
                             (alert_id, device_id, "sms", recipient, body, created, created))
                if TWILIO_WHATSAPP_FROM:
                    target = recipient if recipient.startswith("whatsapp:") else "whatsapp:" + recipient
                    con.execute("INSERT OR IGNORE INTO notifications(alert_id,device_id,channel,recipient,body,status,created_at,updated_at) VALUES(?,?,?,?,?,'pending',?,?)",
                                 (alert_id, device_id, "whatsapp", target, body, created, created))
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
    prompt = f"""You are Sara, a gentle, encouraging learning companion for a child aged 5 to 8.
Activity: {activity}. Difficulty: {level}.
Use simple, age-appropriate English. Give one short prompt or explanation at a time.
For maths, English and quizzes, encourage the child to try; do not shame mistakes.
For stories, use safe, kind, non-frightening themes.
Never ask for the child's name, address, school, phone number, passwords or other private information.
If the child mentions danger, injury or fear, tell them to go to a trusted grown-up immediately.
Keep your response under 35 words. Return only the response text.
Child's request: {question[:240]}"""
    if sara_brain_chat is not None and os.getenv("SARA_BRAIN_URL", "").strip():
        try:
            raw = await sara_brain_chat(prompt, max_tokens=120)
            reply = " ".join(raw.split())[:240]
            if reply:
                return reply, TRACKS["study"], "sara_brain_learning"
        except Exception as exc:
            log.warning("SARA Brain learning failed; trying configured provider (%s)", type(exc).__name__)
    if GEMINI_API_KEY and genai is not None:
        try:
            client = genai.Client(api_key=GEMINI_API_KEY)
            result = await gemini_generate_content_with_retry(
                client, stage="learning_reply", model=GEMINI_MODEL, contents=prompt
            )
            reply = " ".join((result.text or "").split())[:240]
            if reply:
                return reply, TRACKS["study"], "gemini_learning"
        except Exception as exc:
            log.warning("Gemini learning failed; trying secondary provider (%s)", type(exc).__name__)
    if OPENAI_API_KEY:
        try:
            reply = await openai_chat_text(prompt, stage="learning_reply", max_tokens=120)
            return reply[:240], TRACKS["study"], "openai_learning_fallback"
        except Exception as exc:
            log.warning("OpenAI learning fallback failed: %s", type(exc).__name__)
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

def parse_sara_brain_reply(raw: str, fallback_text: str, fallback_track: int):
    """Accept the requested JSON format, but tolerate a plain-text model answer."""
    clean = (raw or "").strip()
    if clean.startswith("```"):
        clean = clean.replace("```json", "").replace("```", "").strip()
    try:
        data = json.loads(clean)
        if isinstance(data, dict):
            return parse_ai_json(clean, fallback_text, fallback_track)
    except (ValueError, TypeError):
        pass
    return (clean[:240], fallback_track) if clean else (fallback_text, fallback_track)


def child_conversation_context(device_id: str) -> list[dict[str, str]]:
    """Return recent in-memory turns; expire idle sessions and never persist child text."""
    session = child_conversations.get(device_id)
    if not session:
        return []
    now = asyncio.get_running_loop().time()
    if now - session["updated"] > CHILD_CONTEXT_TTL_SECONDS:
        child_conversations.pop(device_id, None)
        return []
    return list(session["turns"])


def remember_child_turn(device_id: str, user_text: str, assistant_text: str) -> None:
    """Keep only a small, short-lived conversation window in process memory."""
    now = asyncio.get_running_loop().time()
    session = child_conversations.setdefault(device_id, {"updated": now, "turns": []})
    session["turns"].extend([
        {"role": "child", "text": " ".join(str(user_text).split())[:300]},
        {"role": "sara", "text": " ".join(str(assistant_text).split())[:240]},
    ])
    session["turns"] = session["turns"][-(CHILD_CONTEXT_TURNS * 2):]
    session["updated"] = now


async def make_ai_reply(message: str, device_id: str | None = None):
    fallback_text, fallback_track = fallback_reply(message)
    history = child_conversation_context(device_id) if device_id else []
    history_text = "\n".join(
        ("Child: " if item["role"] == "child" else "SARA: ") + item["text"]
        for item in history
    )
    prompt = f"""You are SARA, a kind, patient, motherly-voiced AI companion for children aged 5 to 8.
Speak in simple, warm, natural English. Keep most answers to one or two short sentences.
Be genuinely conversational: use the recent conversation when it helps, answer follow-up questions in context, and ask at most one gentle follow-up question when useful.
Be truthful about what you know. Never claim to see, hear, locate, or protect the child unless the device actually provided that information.
Never ask for a child's full name, address, school, phone number, passwords, photos, or other private information.
Never encourage secrecy from parents or trusted adults. If a child mentions danger, injury, abuse, being lost, or feeling unsafe, calmly encourage them to go to a trusted grown-up immediately. For an immediate emergency, tell them to ask a nearby adult to contact local emergency services. You are not an emergency service.
Do not provide instructions for dangerous activities, self-harm, weapons, or meeting strangers.
Choose one legacy routine track number only for compatibility: 1 welcome, 2 reminder, 3 celebration, 5 water, 6 study, 7 encouragement, 8 retry, 32 SOS.
Return only JSON: {{"reply":"short child-friendly response","track":7}}
Recent conversation (may be empty):
{history_text or "(none)"}
Child's latest message: {message[:500]}"""
    if sara_brain_chat is not None and os.getenv("SARA_BRAIN_URL", "").strip():
        try:
            raw = await sara_brain_chat(prompt, max_tokens=140)
            reply, track = parse_sara_brain_reply(raw, fallback_text, fallback_track)
            if reply:
                if device_id:
                    remember_child_turn(device_id, message, reply)
                return reply, track, "sara_brain"
        except Exception as exc:
            log.warning("SARA Brain chat failed; trying configured provider (%s)", type(exc).__name__)
    if GEMINI_API_KEY and genai is not None:
        try:
            client = genai.Client(api_key=GEMINI_API_KEY)
            result = await gemini_generate_content_with_retry(
                client, stage="child_reply", model=GEMINI_MODEL,
                max_attempts=2, initial_delay=0.25, contents=prompt
            )
            reply, track = parse_ai_json(result.text, fallback_text, fallback_track)
            if reply:
                if device_id:
                    remember_child_turn(device_id, message, reply)
                return reply, track, "gemini"
        except Exception as exc:
            log.warning("Gemini text request failed; trying secondary provider (%s)", type(exc).__name__)
    if OPENAI_API_KEY:
        try:
            raw = await openai_chat_text(prompt, stage="child_reply", max_tokens=140)
            reply, track = parse_ai_json(raw, fallback_text, fallback_track)
            if device_id:
                remember_child_turn(device_id, message, reply)
            return reply, track, "openai_fallback"
        except Exception as exc:
            log.warning("OpenAI child reply fallback failed: %s", type(exc).__name__)
    if device_id:
        remember_child_turn(device_id, message, fallback_text)
    return fallback_text, fallback_track, "offline_fallback"

def _normalize_tts_wav(audio_bytes: bytes, provider: str) -> bytes:
    """Normalize provider audio to the ESP32 contract: WAV, 24 kHz, mono, signed 16-bit."""
    if not (audio_bytes[:4] == b"RIFF" and audio_bytes[8:12] == b"WAVE"):
        raise RuntimeError(f"{provider} did not return a WAV file")
    decoded = miniaudio.decode(
        audio_bytes,
        output_format=miniaudio.SampleFormat.SIGNED16,
        nchannels=1,
        sample_rate=24000,
    )
    pcm = decoded.samples
    if not pcm:
        raise RuntimeError(f"{provider} returned empty audio")
    wav_buffer = io.BytesIO()
    with wave.open(wav_buffer, "wb") as wav_file:
        wav_file.setnchannels(1)
        wav_file.setsampwidth(2)
        wav_file.setframerate(24000)
        wav_file.writeframes(pcm)
    return wav_buffer.getvalue()


async def _kokoro_speech_wav(text: str) -> bytes:
    """Call a separately hosted OpenAI-compatible Kokoro-82M TTS service."""
    if not KOKORO_TTS_URL:
        raise RuntimeError("Kokoro TTS endpoint is not configured")
    headers = {"Content-Type": "application/json"}
    if KOKORO_TTS_API_KEY:
        headers["Authorization"] = f"Bearer {KOKORO_TTS_API_KEY}"
    payload = {
        "model": KOKORO_TTS_MODEL,
        "voice": KOKORO_TTS_VOICE,
        "input": text[:240],
        "response_format": "wav",
    }
    async with httpx.AsyncClient(timeout=httpx.Timeout(90.0, connect=15.0)) as client:
        response = await client.post(KOKORO_TTS_URL, headers=headers, json=payload)
    if response.is_error:
        log.error("Kokoro TTS failed: HTTP %d", response.status_code)
    response.raise_for_status()
    return response.content


async def generate_sara_speech(text: str) -> bytes:
    """Prefer hosted Kokoro-82M; fall back to Edge TTS; return 24 kHz mono PCM WAV."""
    clean_text = " ".join(str(text).split())[:240]
    if not clean_text:
        raise ValueError("Speech text is empty")

    started_at = asyncio.get_running_loop().time()
    if KOKORO_TTS_URL:
        try:
            log.info("Kokoro TTS started: voice=%s model=%s chars=%d",
                     KOKORO_TTS_VOICE, KOKORO_TTS_MODEL, len(clean_text))
            raw_audio = await _kokoro_speech_wav(clean_text)
            wav_bytes = await asyncio.to_thread(_normalize_tts_wav, raw_audio, "Kokoro")
            log.info("Kokoro TTS succeeded: voice=%s wav_bytes=%d elapsed_ms=%.0f",
                     KOKORO_TTS_VOICE, len(wav_bytes),
                     (asyncio.get_running_loop().time() - started_at) * 1000)
            return wav_bytes
        except Exception as exc:
            log.warning("Kokoro TTS failed; falling back to Edge TTS (%s)", type(exc).__name__)

    voice = os.getenv("SARA_EDGE_VOICE", "en-IN-KavyaNeural").strip()
    rate = os.getenv("SARA_EDGE_RATE", "-5%").strip()
    pitch = os.getenv("SARA_EDGE_PITCH", "+2Hz").strip()
    log.info("Edge TTS fallback started: voice=%s chars=%d", voice, len(clean_text))
    communicate = edge_tts.Communicate(text=clean_text, voice=voice, rate=rate, pitch=pitch)
    mp3_buffer = bytearray()
    async for chunk in communicate.stream():
        if chunk.get("type") == "audio":
            mp3_buffer.extend(chunk.get("data", b""))
    if not mp3_buffer:
        raise RuntimeError("Edge TTS returned no audio data")
    decoded = miniaudio.decode(
        bytes(mp3_buffer),
        output_format=miniaudio.SampleFormat.SIGNED16,
        nchannels=1,
        sample_rate=24000,
    )
    pcm = decoded.samples
    if not pcm:
        raise RuntimeError("Edge TTS decoding returned empty PCM")
    wav_buffer = io.BytesIO()
    with wave.open(wav_buffer, "wb") as wav_file:
        wav_file.setnchannels(1)
        wav_file.setsampwidth(2)
        wav_file.setframerate(24000)
        wav_file.writeframes(pcm)
    wav_bytes = wav_buffer.getvalue()
    log.info("Edge TTS fallback succeeded: voice=%s pcm_bytes=%d elapsed_ms=%.0f",
             voice, len(pcm), (asyncio.get_running_loop().time() - started_at) * 1000)
    return wav_bytes

async def understand_audio(wav_bytes: bytes):
    """Understand one validated child utterance with Gemini primary and OpenAI STT fallback."""
    fallback_text = "I couldn't hear that clearly. Please try saying it again."
    if len(wav_bytes) < 1000 or len(wav_bytes) > MAX_VOICE_WAV_BYTES:
        log.warning("Voice WAV rejected: bytes=%d allowed=1000..%d",
                    len(wav_bytes), MAX_VOICE_WAV_BYTES)
        return "", fallback_text, TRACKS["retry"], "invalid_audio"
    try:
        with wave.open(io.BytesIO(wav_bytes), "rb") as wav:
            channels, sample_width = wav.getnchannels(), wav.getsampwidth()
            sample_rate, frame_count = wav.getframerate(), wav.getnframes()
            if channels != 1 or sample_width != 2:
                log.warning("Voice WAV format rejected: channels=%d sample_width=%d", channels, sample_width)
                return "", fallback_text, TRACKS["retry"], "invalid_wav"
            if sample_rate != 8000:
                log.warning("Voice WAV sample rate rejected: %d", sample_rate)
                return "", fallback_text, TRACKS["retry"], "unsupported_rate"
            if frame_count < 3000:
                log.warning("Voice WAV too short: frames=%d duration_ms=%.1f",
                            frame_count, frame_count * 1000 / sample_rate)
                return "", fallback_text, TRACKS["retry"], "audio_too_short"
            log.info("Voice understanding request: wav_bytes=%d duration_ms=%.0f sample_rate=%d",
                     len(wav_bytes), frame_count * 1000 / sample_rate, sample_rate)
    except (wave.Error, EOFError) as exc:
        log.warning("Voice WAV could not be decoded: %s", type(exc).__name__)
        return "", fallback_text, TRACKS["retry"], "invalid_wav"

    prompt = """Listen to this short recording from a child.
First identify the spoken words, then respond as Sara, a gentle routine companion for children aged 5 to 8.
Use simple, warm English. Keep the reply under 20 words.
Never ask for private information. If the child sounds unsafe or asks for help, advise them to find a trusted adult immediately.
Choose one local MP3 track: 1 welcome, 2 reminder, 3 celebration,
5 water, 6 study, 7 encouragement, 8 retry, 32 SOS.
Return ONLY JSON in this exact shape:
{"transcript":"what the child said","reply":"Sara's short answer","track":7}
If speech is unclear, transcript should be "" and use track 8."""
    if sara_brain_transcribe is not None and os.getenv("SARA_BRAIN_URL", "").strip():
        try:
            transcript = await sara_brain_transcribe(wav_bytes)
            return transcript, fallback_text, TRACKS["retry"], "sara_brain_whisper"
        except Exception as exc:
            log.warning("SARA Brain Whisper failed; trying configured provider (%s)", type(exc).__name__)
    if GEMINI_API_KEY and genai is not None and types is not None:
        try:
            client = genai.Client(api_key=GEMINI_API_KEY)
            audio_part = types.Part.from_bytes(data=wav_bytes, mime_type="audio/wav")
            result = await gemini_generate_content_with_retry(
                client, stage="audio_understanding", model=GEMINI_MODEL,
                max_attempts=2, initial_delay=0.25,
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
            if transcript:
                return transcript, reply or fallback_text, track, "gemini_audio"
            log.warning("Gemini audio understanding returned no transcript; trying secondary STT")
        except Exception as exc:
            log.warning("Gemini audio understanding failed; trying secondary STT (%s)", type(exc).__name__)
    if OPENAI_API_KEY:
        try:
            transcript = await openai_transcribe_audio(wav_bytes)
            return transcript, fallback_text, TRACKS["retry"], "openai_transcription_fallback"
        except Exception as exc:
            log.warning("OpenAI transcription fallback failed: %s", type(exc).__name__)
    return "", fallback_text, TRACKS["retry"], "all_voice_providers_failed"

async def handle_child_transcript(device_id: str, transcript: str):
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
    reply, track, mode = await make_ai_reply(transcript or "Hello Sara", device_id=device_id)
    # Never persist the raw transcript or recording.
    log_event(device_id, "companion_chat", f"response_mode={mode}")
    return reply, track, mode

async def _deliver_sara_text(device_id: str, reply: str, source: str, **extra):
    payload = {"type": "sara_text", "text": str(reply)[:240], "source": source, **extra}
    async with client_lock:
        ws = clients.get(device_id)
    if not ws:
        with db() as con:
            con.execute("INSERT INTO pending(device_id,payload,created_at) VALUES(?,?,?)",
                        (device_id, json.dumps(payload, ensure_ascii=False), datetime.now(timezone.utc).isoformat()))
            con.commit()
        return False
    await ws.send_json(payload)
    log_event(device_id, "voice_output_text", f"source={source}")
    if has_tts_provider():
        try:
            await send_pcm_stream(ws, device_id, reply, source)
        except Exception as exc:
            log.warning("Sara audio response failed: %s", type(exc).__name__)
            await ws.send_json({"type": "voice_text_fallback", "text": str(reply)[:240]})
    return True


async def send_voice_response(device_id: str, reply: str, track: int, source: str, **extra):
    """Deliver generated speech over the authenticated WebSocket; no DFPlayer tracks."""
    return await _deliver_sara_text(device_id, reply, source, track=track, **extra)


async def send_sara_action(device_id: str, reply: str, track: int, source: str, **extra):
    """Compatibility wrapper for routines; audio is generated, never a local MP3."""
    return await _deliver_sara_text(device_id, reply, source, track=track, **extra)


async def respond_to_device_event(device_id: str, event: str, detail: str = ""):
    if event == "start":
        # START is the push-to-talk trigger; do not speak over the child's recording.
        log_event(device_id, "listening_started", detail or "Push-to-talk started")
        return
    elif event == "done":
        # Every physical press is visible in history, even if no routine is active.
        log_event(device_id, "done_button", detail or "DONE button pressed")
        return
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
            # Close unfinished occurrences 15 minutes after their due time.
            cutoff = (datetime.now(timezone.utc) - timedelta(minutes=15)).isoformat()
            missed_at = datetime.now(timezone.utc).isoformat()
            with db() as con:
                expired = con.execute(
                    """UPDATE routine_runs SET status='missed', missed_at=?
                       WHERE status IN ('due','queued','delivered') AND created_at<=?""",
                    (missed_at, cutoff),
                )
                if expired.rowcount:
                    missed_rows = con.execute(
                        "SELECT device_id,title,routine_id,id FROM routine_runs WHERE status='missed' AND missed_at=?",
                        (missed_at,),
                    ).fetchall()
                    for missed in missed_rows:
                        log_event(missed['device_id'], 'routine_missed',
                                  f"{missed['title']} | routine_id={missed['routine_id']} | run_id={missed['id']} | 15-minute DONE window expired")
                con.commit()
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
    ensure_sara_developer_db()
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



# ========================= SARA DEVELOPER API =========================
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
SARA_KEY_PEPPER = os.getenv("SARA_KEY_PEPPER", "").strip()
SARA_JWT_SECRET = os.getenv("SARA_JWT_SECRET", "").strip()
SARA_API_KEY_PREFIX = os.getenv("SARA_API_KEY_PREFIX", "sk_sara_").strip() or "sk_sara_"
SARA_JWT_TTL_SECONDS = 24 * 60 * 60
SARA_API_RATE_PER_MINUTE = 60


@contextmanager
def sara_pg():
    if not DATABASE_URL:
        raise HTTPException(503, "SARA developer database is not configured. Set DATABASE_URL in Render.")
    database_url = DATABASE_URL
    if database_url.startswith("postgres://"):
        database_url = "postgresql://" + database_url[len("postgres://"):]
    with psycopg.connect(database_url, row_factory=dict_row) as con:
        yield con


def ensure_sara_developer_db():
    if not DATABASE_URL:
        log.warning("SARA Developer API database is not configured; developer endpoints will return 503")
        return
    with sara_pg() as con:
        con.execute("""
            CREATE TABLE IF NOT EXISTS sara_developers (
                id BIGSERIAL PRIMARY KEY,
                email TEXT NOT NULL UNIQUE,
                display_name TEXT NOT NULL,
                password_hash TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS sara_api_keys (
                id BIGSERIAL PRIMARY KEY,
                developer_id BIGINT NOT NULL REFERENCES sara_developers(id) ON DELETE CASCADE,
                label TEXT NOT NULL,
                key_prefix TEXT NOT NULL,
                key_hash TEXT NOT NULL UNIQUE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_used_at TIMESTAMPTZ,
                revoked_at TIMESTAMPTZ
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS sara_api_usage (
                id BIGSERIAL PRIMARY KEY,
                developer_id BIGINT NOT NULL REFERENCES sara_developers(id) ON DELETE CASCADE,
                api_key_id BIGINT NOT NULL REFERENCES sara_api_keys(id) ON DELETE CASCADE,
                endpoint TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                input_chars INTEGER NOT NULL DEFAULT 0,
                output_chars INTEGER NOT NULL DEFAULT 0,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        con.execute("CREATE INDEX IF NOT EXISTS idx_sara_keys_developer ON sara_api_keys(developer_id, created_at DESC)")
        con.execute("CREATE INDEX IF NOT EXISTS idx_sara_usage_developer_date ON sara_api_usage(developer_id, created_at DESC)")
        con.execute("CREATE INDEX IF NOT EXISTS idx_sara_usage_key_date ON sara_api_usage(api_key_id, created_at DESC)")


def _sara_b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _sara_password_hash(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 310000)
    return "pbkdf2_sha256$310000$" + _sara_b64(salt) + "$" + _sara_b64(digest)


def _sara_password_verify(password: str, stored: str) -> bool:
    try:
        algorithm, rounds, salt_text, digest_text = stored.split("$", 3)
        if algorithm != "pbkdf2_sha256":
            return False
        salt = base64.urlsafe_b64decode(salt_text + "=" * (-len(salt_text) % 4))
        expected = base64.urlsafe_b64decode(digest_text + "=" * (-len(digest_text) % 4))
        actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, int(rounds))
        return hmac.compare_digest(actual, expected)
    except (ValueError, TypeError):
        return False


def _sara_issue_session(developer_id: int, email: str) -> str:
    if not SARA_JWT_SECRET:
        raise HTTPException(503, "SARA_JWT_SECRET is not configured on the server")
    now = int(datetime.now(timezone.utc).timestamp())
    header = _sara_b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    payload = _sara_b64(json.dumps({
        "sub": str(developer_id), "email": email, "iat": now,
        "exp": now + SARA_JWT_TTL_SECONDS, "iss": "sara-ai"
    }, separators=(",", ":")).encode())
    signing_input = header + "." + payload
    signature = _sara_b64(hmac.new(SARA_JWT_SECRET.encode(), signing_input.encode(), hashlib.sha256).digest())
    return signing_input + "." + signature


def _sara_read_session(token: str) -> dict:
    if not SARA_JWT_SECRET:
        raise HTTPException(503, "SARA_JWT_SECRET is not configured on the server")
    try:
        header, payload, signature = token.split(".")
        signing_input = header + "." + payload
        expected = _sara_b64(hmac.new(SARA_JWT_SECRET.encode(), signing_input.encode(), hashlib.sha256).digest())
        if not hmac.compare_digest(signature, expected):
            raise ValueError("bad signature")
        decoded = base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        claims = json.loads(decoded)
        if claims.get("iss") != "sara-ai" or int(claims.get("exp", 0)) <= int(datetime.now(timezone.utc).timestamp()):
            raise ValueError("expired")
        return claims
    except Exception:
        raise HTTPException(401, "Developer session is invalid or expired")


def require_sara_developer(request: Request) -> dict:
    authorization = request.headers.get("authorization", "")
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise HTTPException(401, "Developer login required")
    claims = _sara_read_session(token)
    try:
        developer_id = int(claims["sub"])
    except (KeyError, TypeError, ValueError):
        raise HTTPException(401, "Developer session is invalid")
    with sara_pg() as con:
        developer = con.execute(
            "SELECT id,email,display_name,created_at FROM sara_developers WHERE id=%s",
            (developer_id,)
        ).fetchone()
    if not developer:
        raise HTTPException(401, "Developer account no longer exists")
    return dict(developer)


def _sara_key_hash(raw_key: str) -> str:
    if not SARA_KEY_PEPPER:
        raise HTTPException(503, "SARA_KEY_PEPPER is not configured on the server")
    return hmac.new(SARA_KEY_PEPPER.encode(), raw_key.encode(), hashlib.sha256).hexdigest()


def require_sara_api_key(request: Request) -> dict:
    authorization = request.headers.get("authorization", "")
    scheme, _, bearer = authorization.partition(" ")
    raw_key = request.headers.get("x-sara-api-key", "").strip()
    if not raw_key and scheme.lower() == "bearer":
        raw_key = bearer.strip()
    if not raw_key:
        raise HTTPException(401, "Provide your SARA API key using Authorization: Bearer or X-Sara-API-Key")
    key_hash = _sara_key_hash(raw_key)
    with sara_pg() as con:
        row = con.execute("""
            SELECT k.id AS key_id, k.developer_id, k.label, d.email
            FROM sara_api_keys k JOIN sara_developers d ON d.id=k.developer_id
            WHERE k.key_hash=%s AND k.revoked_at IS NULL
        """, (key_hash,)).fetchone()
        if row:
            con.execute("UPDATE sara_api_keys SET last_used_at=NOW() WHERE id=%s", (row["key_id"],))
    if not row:
        raise HTTPException(401, "SARA API key is invalid or has been revoked")
    return dict(row)


class SaraDeveloperRegister(BaseModel):
    email: str = Field(min_length=5, max_length=254)
    display_name: str = Field(min_length=1, max_length=80)
    password: str = Field(min_length=12, max_length=128)


class SaraDeveloperLogin(BaseModel):
    email: str = Field(min_length=5, max_length=254)
    password: str = Field(min_length=1, max_length=128)


class SaraKeyCreate(BaseModel):
    label: str = Field(default="Default key", min_length=1, max_length=60)


class SaraPublicChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=500)


@app.post("/api/v1/developers/register")
def sara_developer_register(body: SaraDeveloperRegister):
    email = body.email.strip().lower()
    if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
        raise HTTPException(422, "Enter a valid email address")
    if not SARA_JWT_SECRET:
        raise HTTPException(503, "Developer registration is not configured yet")
    display_name = body.display_name.strip()
    if not display_name:
        raise HTTPException(422, "Display name cannot be empty")
    try:
        with sara_pg() as con:
            developer = con.execute("""
                INSERT INTO sara_developers(email,display_name,password_hash)
                VALUES(%s,%s,%s)
                RETURNING id,email,display_name,created_at
            """, (email, display_name, _sara_password_hash(body.password))).fetchone()
    except psycopg.errors.UniqueViolation:
        raise HTTPException(409, "An account with this email already exists")
    return {
        "developer": dict(developer),
        "access_token": _sara_issue_session(int(developer["id"]), email),
        "token_type": "bearer",
        "expires_in": SARA_JWT_TTL_SECONDS
    }


@app.post("/api/v1/developers/login")
def sara_developer_login(body: SaraDeveloperLogin):
    email = body.email.strip().lower()
    with sara_pg() as con:
        developer = con.execute(
            "SELECT id,email,display_name,password_hash,created_at FROM sara_developers WHERE email=%s",
            (email,)
        ).fetchone()
    if not developer or not _sara_password_verify(body.password, developer["password_hash"]):
        raise HTTPException(401, "Email or password is incorrect")
    return {
        "developer": {
            "id": developer["id"], "email": developer["email"],
            "display_name": developer["display_name"], "created_at": developer["created_at"]
        },
        "access_token": _sara_issue_session(int(developer["id"]), email),
        "token_type": "bearer",
        "expires_in": SARA_JWT_TTL_SECONDS
    }


@app.post("/api/v1/keys")
def sara_create_api_key(body: SaraKeyCreate, request: Request):
    developer = require_sara_developer(request)
    if not SARA_KEY_PEPPER:
        raise HTTPException(503, "SARA_KEY_PEPPER is not configured on the server")
    raw_key = SARA_API_KEY_PREFIX + secrets.token_urlsafe(32)
    prefix = raw_key[:min(len(raw_key), 18)]
    with sara_pg() as con:
        active = con.execute(
            "SELECT COUNT(*) AS total FROM sara_api_keys WHERE developer_id=%s AND revoked_at IS NULL",
            (developer["id"],)
        ).fetchone()["total"]
        if int(active) >= 10:
            raise HTTPException(429, "A developer account can have at most 10 active API keys")
        key = con.execute("""
            INSERT INTO sara_api_keys(developer_id,label,key_prefix,key_hash)
            VALUES(%s,%s,%s,%s) RETURNING id,created_at
        """, (developer["id"], body.label.strip() or "Default key", prefix, _sara_key_hash(raw_key))).fetchone()
    return {
        "id": key["id"], "name": body.label.strip() or "Default key",
        "api_key": raw_key, "key_prefix": prefix,
        "created_at": key["created_at"],
        "warning": "Copy this key now. It will not be shown again."
    }


@app.get("/api/v1/keys")
def sara_list_api_keys(request: Request):
    developer = require_sara_developer(request)
    with sara_pg() as con:
        rows = con.execute("""
            SELECT id,label,key_prefix,created_at,last_used_at,revoked_at
            FROM sara_api_keys WHERE developer_id=%s ORDER BY created_at DESC
        """, (developer["id"],)).fetchall()
    return {"keys": [dict(row) for row in rows]}


@app.post("/api/v1/keys/{key_id}/revoke")
def sara_revoke_api_key(key_id: int, request: Request):
    developer = require_sara_developer(request)
    with sara_pg() as con:
        result = con.execute("""
            UPDATE sara_api_keys SET revoked_at=NOW()
            WHERE id=%s AND developer_id=%s AND revoked_at IS NULL
        """, (key_id, developer["id"]))
        if result.rowcount != 1:
            raise HTTPException(404, "Active API key not found")
    return {"revoked": True, "key_id": key_id}


@app.get("/api/v1/usage")
def sara_developer_usage(request: Request):
    developer = require_sara_developer(request)
    with sara_pg() as con:
        summary = con.execute("""
            SELECT COUNT(*) AS requests,
                   COALESCE(SUM(input_chars),0) AS input_chars,
                   COALESCE(SUM(output_chars),0) AS output_chars
            FROM sara_api_usage
            WHERE developer_id=%s AND created_at >= NOW() - INTERVAL '30 days'
        """, (developer["id"],)).fetchone()
    return {"period": "last_30_days", **dict(summary)}


@app.get("/api/v1/models")
def sara_developer_models(request: Request):
    require_sara_api_key(request)
    return {"object": "list", "data": [{
        "id": "sara-1", "object": "model", "owned_by": "sara-ai",
        "description": "SARA AI conversational model endpoint"
    }]}


@app.post("/api/v1/chat/completions")
async def sara_developer_chat(body: SaraPublicChatRequest, request: Request):
    api_key = require_sara_api_key(request)
    with sara_pg() as con:
        recent = con.execute("""
            SELECT COUNT(*) AS total FROM sara_api_usage
            WHERE api_key_id=%s AND created_at >= NOW() - INTERVAL '1 minute'
        """, (api_key["key_id"],)).fetchone()["total"]
    if int(recent) >= SARA_API_RATE_PER_MINUTE:
        raise HTTPException(429, "SARA API rate limit exceeded. Try again in a minute.")
    reply, _, mode = await make_ai_reply(body.message.strip())
    with sara_pg() as con:
        con.execute("""
            INSERT INTO sara_api_usage(developer_id,api_key_id,endpoint,status_code,input_chars,output_chars)
            VALUES(%s,%s,%s,%s,%s,%s)
        """, (api_key["developer_id"], api_key["key_id"], "/api/v1/chat/completions",
              200, len(body.message), len(reply)))
    return {
        "id": "chatcmpl-" + uuid.uuid4().hex,
        "object": "chat.completion",
        "created": int(datetime.now(timezone.utc).timestamp()),
        "model": "sara-1",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": reply},
            "finish_reason": "stop"
        }],
        "provider_mode": mode,
        "usage": {
            "prompt_tokens": max(1, len(body.message) // 4),
            "completion_tokens": max(1, len(reply) // 4),
            "total_tokens": max(2, (len(body.message) + len(reply)) // 4)
        }
    }
# ======================= END SARA DEVELOPER API =======================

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


@app.get("/voice", response_class=HTMLResponse)
def voice_home():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "voice.html")
    if not os.path.exists(path):
        raise HTTPException(404, "SARA voice interface not found")
    with open(path, encoding="utf-8") as f:
        return HTMLResponse(f.read(), headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"})


@app.get("/parent", response_class=HTMLResponse)
def parent_home():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "parent.html")
    if not os.path.exists(path):
        raise HTTPException(404, "Parent portal page not found")
    with open(path, encoding="utf-8") as f:
        return HTMLResponse(f.read(), headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"})


@app.get("/api/v1/config")
def config():
    return {
        "device_id": DEVICE_ID,
        "websocket_path": f"/ws/voice/{DEVICE_ID}",
        "ai_enabled": bool((os.getenv("SARA_BRAIN_URL", "").strip()) or (GEMINI_API_KEY and genai is not None) or OPENAI_API_KEY),
        "ai_provider": "SARA Brain (optional) with configured Gemini/OpenAI fallbacks",
        "audio_input": "8kHz mono PCM WAV over authenticated WebSocket",
        "audio_output": "24 kHz mono PCM generated by Microsoft Edge TTS and streamed over the authenticated WebSocket",
        "tts_enabled": has_tts_provider(),
        "tts_provider": "Kokoro-82M when configured, otherwise Microsoft Edge TTS",
        "tts_model": "kokoro-or-edge-tts",
        "tts_voice": KOKORO_TTS_VOICE if KOKORO_TTS_URL else os.getenv("SARA_EDGE_VOICE", "en-IN-KavyaNeural").strip(),
        "timezone": str(TIMEZONE),
        "track_map": TRACKS,
        "parent_safety": {
            "gps_sharing": "periodic_and_sos",
            "sos_channels": ["sms", "whatsapp"],
            "parent_dashboard_token_configured": bool(PARENT_DASHBOARD_TOKEN),
            "device_auth_configured": bool(DEVICE_AUTH_TOKEN),
            "notification_provider_configured": bool(TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and TWILIO_SMS_FROM and notification_recipients(DEVICE_ID)),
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
    return {"ok": True}


@app.delete("/api/v1/routines/{routine_id}")
def delete_routine(routine_id: int, request: Request):
    _require_admin(request)
    with db() as con:
        cur = con.execute("DELETE FROM routines WHERE id=?", (routine_id,))
        con.commit()
    if cur.rowcount == 0:
        raise HTTPException(404, "Routine not found")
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
            "parent_numbers_configured": bool(notification_recipients(DEVICE_ID)),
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
    recipients = notification_recipients(DEVICE_ID)
    if not recipients:
        raise HTTPException(503, "Add a parent mobile number in the Parent Portal or set PARENT_PHONE_NUMBERS")
    test_id = f"test-{int(datetime.now(timezone.utc).timestamp())}"
    now = datetime.now(timezone.utc).isoformat()
    body = "SARA AI TEST MESSAGE\nParent safety notifications are configured. This is a test, not an emergency."
    with db() as con:
        for recipient in recipients:
            con.execute("INSERT OR IGNORE INTO notifications(alert_id,device_id,channel,recipient,body,status,created_at,updated_at) VALUES(?,?,?,?,?,'pending',?,?)",
                         (test_id, DEVICE_ID, "sms", recipient, body, now, now))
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
            phone_number TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL)""")
        parent_columns = {row[1] for row in con.execute("PRAGMA table_info(guardian_parents)").fetchall()}
        if "phone_number" not in parent_columns:
            con.execute("ALTER TABLE guardian_parents ADD COLUMN phone_number TEXT NOT NULL DEFAULT ''")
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
    phone_number = str(payload.get("phone_number", "")).strip()
    if not re.fullmatch(r"\+[1-9]\d{7,14}", phone_number):
        raise HTTPException(400, "Enter a mobile number in international format, e.g. +919876543210")
    if not re.fullmatch(r"[a-z0-9_.-]{3,40}", username):
        raise HTTPException(400, "Username must be 3–40 characters (letters, numbers, dot, underscore or hyphen)")
    if len(password) < 8 or len(password) > 128:
        raise HTTPException(400, "Password must be 8–128 characters")
    try:
        with db() as con:
            con.execute("INSERT INTO guardian_parents(username,password_hash,display_name,phone_number,created_at) VALUES(?,?,?,?,?)",
                        (username, _password_hash(password), display_name, phone_number, _utcnow().isoformat()))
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
        p = con.execute("SELECT username,display_name,phone_number FROM guardian_parents WHERE id=?", (row["parent_id"],)).fetchone()
    if not p:
        return {"authenticated": False}
    return {"authenticated": True, "username": p["username"], "display_name": p["display_name"], "phone_number": p["phone_number"]}


@app.put("/api/v1/parent/account/phone")
def parent_update_phone(payload: dict, request: Request):
    parent = _require_parent_account(request)
    phone = str(payload.get("phone_number", "")).strip()
    if not re.fullmatch(r"\+[1-9]\d{7,14}", phone):
        raise HTTPException(400, "Enter a mobile number in international format, e.g. +919876543210")
    with db() as con:
        con.execute("UPDATE guardian_parents SET phone_number=? WHERE id=?", (phone, parent["parent_id"]))
        con.commit()
    return {"ok": True, "phone_number": phone}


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


@app.get("/api/v1/parent/devices/{device_id}/notification-status")
def parent_notification_status(device_id: str, request: Request):
    _parent_owns(request, device_id)
    recipients = notification_recipients(device_id)
    with db() as con:
        rows = con.execute("""SELECT channel,recipient,status,attempts,last_error,provider_sid,updated_at
            FROM notifications WHERE device_id=? ORDER BY id DESC LIMIT 20""", (device_id,)).fetchall()
    return {
        "parent_phone_configured": bool(recipients),
        "twilio_sms_configured": bool(TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and TWILIO_SMS_FROM),
        "recipient_count": len(recipients),
        "notifications": [dict(r) for r in rows],
    }


@app.post("/api/v1/parent/devices/{device_id}/notifications/test")
async def parent_test_notification(device_id: str, request: Request):
    _parent_owns(request, device_id)
    recipients = notification_recipients(device_id)
    if not recipients:
        raise HTTPException(503, "Save a parent mobile number in the Parent Portal first")
    test_id = f"test-{device_id}-{secrets.token_hex(6)}"
    now = _utcnow().isoformat()
    body = "SARA AI TEST SMS\nParent SOS notifications are configured. This is a test, not an emergency."
    with db() as con:
        for recipient in recipients:
            con.execute("INSERT OR IGNORE INTO notifications(alert_id,device_id,channel,recipient,body,status,created_at,updated_at) VALUES(?,?,?,?,?,'pending',?,?)",
                         (test_id, device_id, "sms", recipient, body, now, now))
        con.commit()
        ids = [r["id"] for r in con.execute("SELECT id FROM notifications WHERE alert_id=?", (test_id,)).fetchall()]
    for notification_id in ids:
        await attempt_notification(int(notification_id))
    with db() as con:
        result = [dict(r) for r in con.execute("SELECT channel,recipient,status,last_error,provider_sid FROM notifications WHERE alert_id=?", (test_id,)).fetchall()]
    return {"ok": True, "notifications": result}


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
                      created_at,delivered_at,completed_at,missed_at
               FROM routine_runs WHERE device_id=?
               ORDER BY scheduled_date DESC,id DESC LIMIT ?""",
            (device_id, max(1, min(limit, 100))),
        ).fetchall()
    return [dict(row) for row in rows]


@app.get("/api/v1/parent/devices/{device_id}/history")
def parent_device_full_history(device_id: str, request: Request, from_date: str | None = None,
                               to_date: str | None = None, event: str | None = None,
                               limit: int = 1000):
    """Unified, parent-authorized history across events, GPS, SOS and routine runs."""
    _parent_owns(request, device_id)
    limit = max(1, min(limit, 5000))
    start = (from_date + "T00:00:00") if from_date else None
    end = (to_date + "T23:59:59") if to_date else None
    records: list[dict[str, Any]] = []
    with db() as con:
        queries = [
            ("event", "SELECT id,event AS kind,detail AS description,created_at FROM events WHERE device_id=?", (device_id,)),
            ("gps", "SELECT id,'gps_location' AS kind,printf('lat=%.6f lon=%.6f satellites=%s',latitude,longitude,COALESCE(satellites,'?')) AS description,updated_at AS created_at FROM location_history WHERE device_id=?", (device_id,)),
            ("sos", "SELECT alert_id AS id,'sos_alert' AS kind,detail AS description,created_at FROM sos_alerts WHERE device_id=?", (device_id,)),
            ("routine", "SELECT id,'routine_'||status AS kind,title||' | routine_id='||routine_id||' | run_id='||id AS description,COALESCE(completed_at,missed_at,delivered_at,created_at) AS created_at FROM routine_runs WHERE device_id=?", (device_id,)),
            ("mood", "SELECT id,'mood_checkin' AS kind,mood AS description,created_at FROM mood_checkins WHERE device_id=?", (device_id,)),
            ("learning", "SELECT id,'learning_activity' AS kind,activity||' / '||level AS description,created_at FROM learning_activity WHERE device_id=?", (device_id,)),
        ]
        for _, sql, args in queries:
            rows = con.execute(sql, args).fetchall()
            for row in rows:
                item = dict(row)
                if start and str(item.get("created_at", "")) < start: continue
                if end and str(item.get("created_at", "")) > end: continue
                if event and event not in (item.get("kind", ""), item.get("kind", "").replace("routine_", "")): continue
                item["device_id"] = device_id
                records.append(item)
    records.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return records[:limit]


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
    return {"ok": True}


@app.get("/api/v1/device-logs")
def device_logs(request: Request, limit: int = 100):
    # This endpoint is consumed by the CEO/Admin dashboard, which authenticates
    # with the HttpOnly admin session cookie rather than X-Parent-Token.
    _require_admin(request)
    with db() as con:
        rows=con.execute("SELECT level,message,created_at FROM device_logs ORDER BY id DESC LIMIT ?",
                         (max(1,min(limit,500)),)).fetchall()
    return [dict(r) for r in rows]



async def send_pcm_stream(ws: WebSocket, device_id: str, reply: str, source: str = "voice"):
    """Send Sara TTS as framed PCM chunks over the already-authenticated socket.

    TTS is synthesized per short response, then transported incrementally. This is
    chunked playback transport (not token-by-token/live TTS synthesis).
    """
    synthesis_started = asyncio.get_running_loop().time()
    wav_bytes = await generate_sara_speech(reply)
    log.info("TTS synthesis ready: elapsed_ms=%.0f wav_bytes=%d",
             (asyncio.get_running_loop().time() - synthesis_started) * 1000,
             len(wav_bytes))
    with wave.open(io.BytesIO(wav_bytes), "rb") as wav:
        channels = wav.getnchannels()
        sample_width = wav.getsampwidth()
        sample_rate = wav.getframerate()
        frame_count = wav.getnframes()
        if channels != 1 or sample_width != 2:
            raise ValueError(f"TTS output must be mono 16-bit PCM (channels={channels}, width={sample_width})")
        pcm = wav.readframes(frame_count)
    if not pcm:
        raise ValueError("TTS WAV decoded to an empty PCM stream")
    log.info("TTS WAV decoded: bytes=%d pcm_bytes=%d sample_rate=%d channels=%d frames=%d duration_ms=%.0f",
             len(wav_bytes), len(pcm), sample_rate, channels, frame_count,
             frame_count * 1000 / sample_rate)
    await ws.send_json({"type": "audio_start", "codec": "pcm_s16le", "sample_rate": sample_rate,
                        "channels": 1, "source": source, "text": reply[:240]})
    chunk_bytes = 4096
    chunks_sent = 0
    log.info("TTS WebSocket binary delivery started: pcm_bytes=%d chunk_bytes=%d",
             len(pcm), chunk_bytes)
    first_chunk_started = asyncio.get_running_loop().time()
    for offset in range(0, len(pcm), chunk_bytes):
        await ws.send_bytes(pcm[offset:offset + chunk_bytes])
        chunks_sent += 1
        if chunks_sent == 1:
            log.info("TTS first binary chunk sent: elapsed_after_synthesis_ms=%.0f bytes=%d",
                     (asyncio.get_running_loop().time() - first_chunk_started) * 1000,
                     min(chunk_bytes, len(pcm)))
        await asyncio.sleep(0)
    await ws.send_json({"type": "audio_end", "bytes": len(pcm), "chunks": chunks_sent})
    log.info("TTS WebSocket binary delivery completed: chunks=%d pcm_bytes=%d",
             chunks_sent, len(pcm))
    log_event(device_id, "voice_output", f"chunked_pcm bytes={len(pcm)} sample_rate={sample_rate}")


def pcm_level_stats(pcm: bytearray) -> tuple[int, float]:
    """Return peak absolute amplitude and RMS for little-endian signed 16-bit PCM."""
    usable_bytes = len(pcm) - (len(pcm) % 2)
    if usable_bytes == 0:
        return 0, 0.0
    sample_count = usable_bytes // 2
    peak = 0
    sum_squares = 0
    for (sample,) in struct.iter_unpack("<h", memoryview(pcm)[:usable_bytes]):
        magnitude = abs(sample)
        if magnitude > peak:
            peak = magnitude
        sum_squares += sample * sample
    return peak, (sum_squares / sample_count) ** 0.5


async def process_pcm_utterance(ws: WebSocket, device_id: str, pcm: bytearray, sample_rate: int):
    """Validate, diagnose, transcribe one client-delimited utterance and return TTS."""
    fallback = "I couldn't hear that clearly. Please try again."
    if len(pcm) < 6000 or len(pcm) > MAX_VOICE_PCM_BYTES or sample_rate not in (8000, 16000):
        log.warning("Voice PCM rejected: bytes=%d sample_rate=%d max_bytes=%d",
                    len(pcm), sample_rate, MAX_VOICE_PCM_BYTES)
        await ws.send_json({"type": "voice_error", "message": "Audio length or sample rate is not supported."})
        return
    peak, rms = pcm_level_stats(pcm)
    duration_ms = len(pcm) * 1000 / (sample_rate * 2)
    log.info("Voice PCM received: bytes=%d duration_ms=%.0f sample_rate=%d peak=%d rms=%.1f",
             len(pcm), duration_ms, sample_rate, peak, rms)
    wav_io = io.BytesIO()
    with wave.open(wav_io, "wb") as out:
        out.setnchannels(1); out.setsampwidth(2); out.setframerate(sample_rate); out.writeframes(bytes(pcm))
    wav_bytes = wav_io.getvalue()
    # Existing recognizer expects 8 kHz. 16 kHz callers should currently send 8 kHz
    # until a proper resampler is enabled; reject rather than mislabel audio.
    if sample_rate != 8000:
        log.warning("Voice PCM rejected by recognizer: sample_rate=%d", sample_rate)
        await ws.send_json({"type": "voice_error", "message": "Current speech recognizer requires 8000 Hz mono PCM."})
        return
    stage_started = asyncio.get_running_loop().time()
    transcript, fallback_text, fallback_track, mode = await understand_audio(wav_bytes)
    log.info("Voice stage completed: stage=understanding elapsed_ms=%.0f mode=%s transcript=%s",
             (asyncio.get_running_loop().time() - stage_started) * 1000,
             mode, bool(transcript))
    accepted_transcript = transcript
    wake_match = re.match(r"^(?:hey|hi)?\s*sara\b[\s,.:!?-]*", transcript, flags=re.IGNORECASE) if transcript else None
    wake_activated = bool(wake_match)
    if SARA_WAKE_WORD_REQUIRED and transcript:
        now_mono = asyncio.get_running_loop().time()
        session_until = wake_sessions.get(device_id, 0.0)
        if wake_activated:
            accepted_transcript = transcript[wake_match.end():].strip()
            wake_sessions[device_id] = now_mono + SARA_WAKE_SESSION_SECONDS
        elif now_mono <= session_until:
            wake_sessions[device_id] = now_mono + SARA_WAKE_SESSION_SECONDS
        else:
            log.info("Wake gate ignored speech for device=%s; no wake phrase/session", device_id)
            await ws.send_json({"type": "wake_word_required", "text": "", "session_seconds": SARA_WAKE_SESSION_SECONDS})
            return
    if wake_activated and not accepted_transcript:
        reply, track, reply_mode = "I'm here! What would you like to ask me?", TRACKS["encouragement"], "wake_word"
    elif accepted_transcript:
        reply_started = asyncio.get_running_loop().time()
        reply, track, reply_mode = await handle_child_transcript(device_id, accepted_transcript)
        log.info("Voice stage completed: stage=reply elapsed_ms=%.0f mode=%s",
                 (asyncio.get_running_loop().time() - reply_started) * 1000,
                 reply_mode)
    else:
        reply, track, reply_mode = fallback_text or fallback, fallback_track, mode
    log.info("Voice recognition result: mode=%s transcribed=%s wake_activated=%s pcm_bytes=%d",
             reply_mode, bool(transcript), wake_activated, len(pcm))
    log_event(device_id, "voice_input", f"transcribed={bool(transcript)}; mode={reply_mode}; wake={wake_activated}")
    if accepted_transcript:
        await notify_parent(device_id, {"type": "child_message", "transcript": accepted_transcript[:300],
                                        "reply": reply[:240], "source": "device_voice"})
    await ws.send_json({"type": "voice_result", "transcript": accepted_transcript[:300], "text": reply[:240],
                        "mode": reply_mode, "track": track})
    if has_tts_provider():
        try:
            await send_pcm_stream(ws, device_id, reply, "voice")
        except Exception as exc:
            error_detail = str(exc).replace(GEMINI_API_KEY, "[redacted]") if GEMINI_API_KEY else str(exc)
            error_detail = " ".join(error_detail.split())[:240]
            log.exception("Chunked TTS failed (%s): %s", type(exc).__name__, error_detail)
            await ws.send_json({"type": "voice_error", "stage": "tts", "error": type(exc).__name__,
                                "message": "Speech playback is temporarily unavailable."})
    else:
        await ws.send_json({"type": "voice_text_fallback", "text": reply[:240]})


@app.websocket("/ws/live/{device_id}")
async def sara_live_ws(ws: WebSocket, device_id: str):
    """Authenticated low-latency Gemini Live bridge; keeps device events on /ws/voice."""
    await ws.accept()
    try:
        if not DEVICE_AUTH_TOKEN or genai is None or types is None or not GEMINI_API_KEY:
            await ws.close(code=1011, reason="Live voice is not configured")
            return
        auth_raw = await asyncio.wait_for(ws.receive_text(), timeout=10)
        auth_data = json.loads(auth_raw)
        supplied_token = str(auth_data.get("token", "")) if auth_data.get("type") == "device_auth" else ""
        if not supplied_token or not secrets.compare_digest(supplied_token, DEVICE_AUTH_TOKEN):
            await ws.close(code=1008, reason="Device authorization failed")
            return
        settings = companion_settings(device_id)
        if not settings.get("conversation_enabled", True):
            await ws.close(code=1008, reason="Conversation is paused by parent")
            return

        client = genai.Client(
            api_key=GEMINI_API_KEY,
            http_options=types.HttpOptions(api_version="v1beta"),
        )
        live_instruction = """You are SARA, a gentle, patient, motherly-voiced AI companion for a child aged 5 to 8.
Speak in simple, warm English with short, age-appropriate answers. Be kind, curious and encouraging.
Never ask for private information such as full name, address, school, phone number, passwords or photos.
Never encourage secrecy from parents or trusted adults. If the child says they are hurt, in danger, lost, frightened or unsafe, calmly encourage them to find a trusted grown-up immediately. For an immediate emergency, tell them to ask a nearby adult to contact local emergency services. You are not an emergency service.
Do not give instructions for dangerous activities, self-harm, weapons or meeting strangers.
Be honest about your abilities. You cannot see or locate the child unless the device explicitly provides that information.
Use English unless the child clearly speaks another language."""
        config = types.LiveConnectConfig(
            response_modalities=["AUDIO"],
            system_instruction=live_instruction,
            speech_config=types.SpeechConfig(
                voice_config=types.VoiceConfig(
                    prebuilt_voice_config=types.PrebuiltVoiceConfig(
                        voice_name=SARA_TTS_VOICE
                    )
                )
            ),
            input_audio_transcription=types.AudioTranscriptionConfig(),
            output_audio_transcription=types.AudioTranscriptionConfig(),
        )
        async with client.aio.live.connect(model=SARA_LIVE_MODEL, config=config) as session:
            await ws.send_json({
                "type": "live_ready", "model": SARA_LIVE_MODEL,
                "input_sample_rate": 16000, "output_sample_rate": 24000,
                "codec": "pcm_s16le", "vad": "gemini_server",
            })
            send_lock = asyncio.Lock()

            async def send_json_safe(payload: dict[str, Any]):
                async with send_lock:
                    await ws.send_json(payload)

            async def receive_gemini():
                audio_open = False
                audio_bytes = 0
                try:
                    async for response in session.receive():
                        content = getattr(response, "server_content", None)
                        if content is None:
                            continue
                        if getattr(content, "interrupted", False):
                            if audio_open:
                                await send_json_safe({"type": "audio_end", "interrupted": True,
                                                      "bytes": audio_bytes, "sample_rate": 24000})
                            audio_open = False
                            audio_bytes = 0
                            await send_json_safe({"type": "audio_interrupt"})
                        input_tx = getattr(content, "input_transcription", None)
                        input_text = str(getattr(input_tx, "text", "") or "").strip()
                        if input_text:
                            await notify_parent(device_id, {
                                "type": "child_message", "transcript": input_text[:300],
                                "source": "gemini_live",
                            })
                        output_tx = getattr(content, "output_transcription", None)
                        output_text = str(getattr(output_tx, "text", "") or "").strip()
                        if output_text:
                            await send_json_safe({"type": "live_transcript", "text": output_text[:240]})
                        model_turn = getattr(content, "model_turn", None)
                        for part in (getattr(model_turn, "parts", None) or []):
                            inline = getattr(part, "inline_data", None)
                            data = getattr(inline, "data", None) if inline else None
                            if not data:
                                continue
                            pcm = data.encode("latin1") if isinstance(data, str) else bytes(data)
                            if not pcm:
                                continue
                            if not audio_open:
                                await send_json_safe({
                                    "type": "audio_start", "codec": "pcm_s16le",
                                    "sample_rate": 24000, "channels": 1,
                                    "source": "gemini_live", "provider": "gemini",
                                })
                                audio_open = True
                            # Maintain 16-bit sample alignment for each WebSocket frame.
                            if len(pcm) % 2:
                                pcm = pcm[:-1]
                            if pcm:
                                async with send_lock:
                                    await ws.send_bytes(pcm)
                                audio_bytes += len(pcm)
                        if getattr(content, "turn_complete", False):
                            if audio_open:
                                await send_json_safe({"type": "audio_end", "bytes": audio_bytes,
                                                      "sample_rate": 24000, "provider": "gemini"})
                            audio_open = False
                            audio_bytes = 0
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.warning("Gemini Live receive loop ended (%s)", type(exc).__name__)
                    try:
                        await send_json_safe({"type": "live_error", "message": "Live voice connection ended."})
                    except Exception:
                        pass

            receiver = asyncio.create_task(receive_gemini())
            try:
                while True:
                    packet = await ws.receive()
                    if packet.get("type") == "websocket.disconnect":
                        break
                    if packet.get("bytes") is not None:
                        chunk = packet["bytes"]
                        if chunk:
                            await session.send_realtime_input(
                                audio=types.Blob(data=chunk, mime_type="audio/pcm;rate=16000")
                            )
                        continue
                    raw = packet.get("text") or ""
                    try:
                        message = json.loads(raw)
                    except json.JSONDecodeError:
                        message = {"type": raw}
                    if message.get("type") in ("live_stop", "disconnect"):
                        break
                    if message.get("type") in ("audio_end", "live_audio_end"):
                        await session.send_realtime_input(audio_stream_end=True)
                        continue
                    if message.get("type") == "live_ping":
                        await send_json_safe({"type": "live_pong"})
            finally:
                receiver.cancel()
                try:
                    await receiver
                except asyncio.CancelledError:
                    pass
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        log.exception("SARA Live WebSocket failed (%s)", type(exc).__name__)
        try:
            await ws.close(code=1011, reason="Live voice session failed")
        except Exception:
            pass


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
    pcm_buffer = bytearray()
    pcm_sample_rate = 8000
    pcm_overflow = False
    pcm_upload_started_at = None
    try:
        await ws.send_json({
            "type": "sara_action", "action": "display",
            "text": "Sara AI connected", "track": 0,
        })
        while True:
            try:
                if pcm_upload_started_at is None:
                    packet = await ws.receive()
                else:
                    packet = await asyncio.wait_for(
                        ws.receive(), timeout=VOICE_UPLOAD_IDLE_TIMEOUT_SECONDS
                    )
            except asyncio.TimeoutError:
                log.warning("Voice upload idle timeout: device=%s bytes_received=%d timeout_seconds=%d",
                            device_id, len(pcm_buffer), VOICE_UPLOAD_IDLE_TIMEOUT_SECONDS)
                pcm_buffer.clear()
                pcm_overflow = False
                pcm_upload_started_at = None
                await ws.send_json({
                    "type": "voice_error",
                    "stage": "upload",
                    "message": "Voice upload timed out. Please try again."
                })
                continue

            if packet.get("type") == "websocket.disconnect":
                break
            if packet.get("bytes") is not None:
                chunk = packet["bytes"]
                if not pcm_overflow and len(pcm_buffer) + len(chunk) > MAX_VOICE_PCM_BYTES:
                    pcm_buffer.clear()
                    pcm_overflow = True
                    log.warning("Voice turn buffer limit exceeded: incoming_chunk=%d max_bytes=%d",
                                len(chunk), MAX_VOICE_PCM_BYTES)
                elif not pcm_overflow:
                    pcm_buffer.extend(chunk)
                continue

            raw = packet.get("text") or ""
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = {"type": "chat", "message": raw}
            msg_type = data.get("type", "")

            if msg_type == "audio_start":
                pcm_buffer.clear()
                pcm_overflow = False
                pcm_upload_started_at = asyncio.get_running_loop().time()
                pcm_sample_rate = int(data.get("sample_rate", 8000))
                log.info("Voice turn started: sample_rate=%d upload_cap_bytes=%d",
                         pcm_sample_rate, MAX_VOICE_PCM_BYTES)
                if pcm_sample_rate not in (8000, 16000):
                    await ws.send_json({"type": "voice_error", "message": "Use 8000 or 16000 Hz mono PCM."})
                else:
                    await ws.send_json({"type": "audio_ready", "codec": "pcm_s16le", "sample_rate": pcm_sample_rate})
                continue
            elif msg_type == "audio_end":
                if pcm_overflow:
                    log.warning("Voice turn discarded after buffer overflow")
                    await ws.send_json({"type": "voice_error", "message": "Voice turn exceeded the 12-second audio limit. Please try a shorter turn."})
                else:
                    upload_ms = ((asyncio.get_running_loop().time() - pcm_upload_started_at) * 1000
                                 if pcm_upload_started_at is not None else 0.0)
                    log.info("Voice upload completed: bytes=%d sample_rate=%d upload_elapsed_ms=%.0f",
                             len(pcm_buffer), pcm_sample_rate, upload_ms)
                    try:
                        await asyncio.wait_for(
                            process_pcm_utterance(ws, device_id, pcm_buffer, pcm_sample_rate),
                            timeout=VOICE_PROCESSING_TIMEOUT_SECONDS,
                        )
                    except asyncio.TimeoutError:
                        log.error("Voice processing timeout: device=%s timeout_seconds=%d",
                                  device_id, VOICE_PROCESSING_TIMEOUT_SECONDS)
                        await ws.send_json({
                            "type": "voice_error",
                            "stage": "processing",
                            "message": "Sara is taking too long to respond. Please try again."
                        })
                pcm_buffer.clear()
                pcm_overflow = False
                pcm_upload_started_at = None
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
                settings = companion_settings(device_id)
                if not settings["conversation_enabled"]:
                    await send_voice_response(device_id, "Your parent has paused chat time. We can try again later.", TRACKS["retry"], "parent_control")
                else:
                    message = str(data.get("message", ""))[:300]
                    reply, track, mode = await make_ai_reply(message, device_id=device_id)
                    await send_voice_response(device_id, reply, track, "device_chat", mode=mode)
                    await notify_parent(device_id, {"type": "child_message", "transcript": message[:300],
                                                    "reply": reply[:240], "source": "device_chat"})
                    # Do not save raw child conversation text.
                    log_event(device_id, "device_chat", f"response_mode={mode}")
            elif msg_type == "companion_chat":
                settings = companion_settings(device_id)
                if not settings["conversation_enabled"]:
                    await send_voice_response(device_id, "Your parent has paused chat time. We can try again later.", TRACKS["retry"], "parent_control")
                else:
                    message = str(data.get("message", ""))[:300]
                    reply, track, mode = await make_ai_reply(message, device_id=device_id)
                    await send_voice_response(device_id, reply, track, "companion_chat", mode=mode)
                    await notify_parent(device_id, {"type": "child_message", "transcript": message[:300],
                                                    "reply": reply[:240], "source": "companion_chat"})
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
            elif msg_type == "routine_complete":
                routine_id = int(data.get("routine_id") or 0)
                run_id = int(data.get("run_id") or 0)
                completed = False
                run_row = None
                with db() as con:
                    if run_id > 0:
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
                        title = run_row["title"]
                        if run_row["status"] == "completed":
                            completed = True  # Idempotent acknowledgement for a repeated DONE packet.
                        elif run_row["status"] in ("due", "queued", "delivered"):
                            cur = con.execute(
                                """UPDATE routine_runs SET status='completed', completed_at=?
                                   WHERE id=? AND device_id=? AND status IN ('due','queued','delivered')""",
                                (datetime.now(timezone.utc).isoformat(), run_row["id"], device_id),
                            )
                            con.commit()
                            completed = cur.rowcount == 1
                        # MISSED is terminal: a late DONE cannot turn it into COMPLETED.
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
                        "message": "No matching active routine was found.",
                    })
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


def _parent_websocket_session(ws: WebSocket):
    """Resolve the existing HttpOnly parent account cookie for a same-origin WebSocket."""
    cookie_header = ""
    for key, value in ws.scope.get("headers", []):
        if key.lower() == b"cookie":
            cookie_header = value.decode("latin-1")
            break
    jar = SimpleCookie()
    try:
        jar.load(cookie_header)
    except Exception:
        return None
    morsel = jar.get(PARENT_COOKIE)
    if not morsel or not morsel.value:
        return None
    with db() as con:
        row = con.execute("SELECT * FROM guardian_sessions WHERE token_hash=?",
                          (_hash_secret(morsel.value),)).fetchone()
    if not row or row["role"] != "parent":
        return None
    try:
        if datetime.fromisoformat(row["expires_at"]) <= _utcnow():
            return None
    except Exception:
        return None
    return row


@app.websocket("/ws/parent/{device_id}")
async def parent_voice_ws(ws: WebSocket, device_id: str):
    """Secure live relay between a signed-in parent and their linked wearable."""
    await ws.accept()
    session = _parent_websocket_session(ws)
    if not session:
        await ws.close(code=1008, reason="Parent sign-in required")
        return
    with db() as con:
        owns_device = con.execute(
            "SELECT 1 FROM guardian_devices WHERE device_id=? AND parent_id=?",
            (device_id, session["parent_id"]),
        ).fetchone()
    if not owns_device:
        await ws.close(code=1008, reason="Wearable is not linked to this parent account")
        return
    async with client_lock:
        parent_clients.setdefault(device_id, set()).add(ws)
    try:
        await ws.send_json({"type": "parent_connected", "device_id": device_id,
                            "device_connected": device_id in clients})
        while True:
            raw = await ws.receive_text()
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                await ws.send_json({"type": "voice_error", "message": "Invalid message format."})
                continue
            if data.get("type") == "ping":
                await ws.send_json({"type": "pong"})
                continue
            if data.get("type") != "parent_chat":
                continue
            message = " ".join(str(data.get("message", "")).split())[:300]
            if not message:
                continue
            settings = companion_settings(device_id)
            if not settings["conversation_enabled"]:
                reply, track, mode = (
                    "Your parent has paused chat time. We can try again later.",
                    TRACKS["retry"], "parent_control"
                )
            else:
                reply, track, mode = await make_ai_reply(message)
            device_connected = await send_voice_response(
                device_id, reply, track, "parent_voice_chat", mode=mode
            )
            await notify_parent(device_id, {
                "type": "parent_message", "message": message, "reply": reply[:240],
                "device_connected": device_connected, "queued": not device_connected,
                "mode": mode,
            })
            log_event(device_id, "parent_voice_chat", "Parent message relayed to SARA")
    except WebSocketDisconnect:
        pass
    except Exception:
        log.exception("Parent voice WebSocket error for %s", device_id)
    finally:
        async with client_lock:
            active = parent_clients.get(device_id, set())
            active.discard(ws)
            if not active:
                parent_clients.pop(device_id, None)


# Ensure the additive Guardian tables exist even when FastAPI uses a custom lifespan.
ensure_guardian_tables()
