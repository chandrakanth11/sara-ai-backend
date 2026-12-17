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
# Default SARA speech pace: 75% of normal for a slower, child-friendly delivery.
# Applies to Kokoro/OpenAI speed controls and the Edge TTS rate fallback.
SARA_TTS_SPEED = max(0.5, min(1.0, float(os.getenv("SARA_TTS_SPEED", "0.80"))))
KOKORO_TTS_URL = os.getenv("KOKORO_TTS_URL", "").strip()
KOKORO_TTS_API_KEY = os.getenv("KOKORO_TTS_API_KEY", "").strip()
KOKORO_TTS_MODEL = os.getenv("KOKORO_TTS_MODEL", "kokoro").strip()
KOKORO_TTS_VOICE = os.getenv("KOKORO_TTS_VOICE", "af_heart").strip()
# ESP32 live VAD sends up to 12 seconds of 16 kHz mono signed 16-bit PCM.
# 16,000 samples/sec * 2 bytes/sample * 12 sec = 384,000 bytes.
MAX_VOICE_PCM_BYTES = 400_000
MAX_VOICE_WAV_BYTES = MAX_VOICE_PCM_BYTES + 44
# Keep the socket persistent while idle; apply this timeout only after audio_start.
VOICE_UPLOAD_IDLE_TIMEOUT_SECONDS = 20
VOICE_PROCESSING_TIMEOUT_SECONDS = 240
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
# Provider circuit breakers prevent repeating known-bad network calls on every child turn.
tts_provider_cooldowns: dict[str, float] = {}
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
        "input": "Speak warmly and gently, with clear English, a calm natural rhythm, and short pauses between sentences: " + text[:240],
        "response_format": "wav",
        "speed": SARA_TTS_SPEED,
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
            raw = await asyncio.wait_for(sara_brain_chat(prompt, max_tokens=140), timeout=100)
            reply, track = parse_sara_brain_reply(raw, fallback_text, fallback_track)
            if reply:
                if device_id:
                    remember_child_turn(device_id, message, reply)
                return reply, track, "sara_brain"
            log.warning("SARA Brain returned no usable reply; using safe local fallback")
        except Exception as exc:
            log.warning("SARA Brain chat failed (%s); using safe local fallback", type(exc).__name__)
    if device_id:
        remember_child_turn(device_id, message, fallback_text)
    return fallback_text, fallback_track, "sara_brain_fallback"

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
        "speed": SARA_TTS_SPEED,
    }
    async with httpx.AsyncClient(timeout=httpx.Timeout(55.0, connect=12.0)) as client:
        response = await client.post(KOKORO_TTS_URL, headers=headers, json=payload)
    if response.is_error:
        log.error("Kokoro TTS failed: HTTP %d", response.status_code)
    response.raise_for_status()
    return response.content


async def _edge_speech_wav(text: str) -> bytes:
    """Edge neural voice with bounded retries and a slow, natural child-friendly pace."""
    voice = os.getenv("SARA_EDGE_VOICE", "en-IN-NeerjaNeural").strip()
    rate = os.getenv("SARA_EDGE_RATE", "-20%").strip()
    pitch = os.getenv("SARA_EDGE_PITCH", "+0Hz").strip()
    last_error = None
    for attempt in range(2):
        try:
            communicate = edge_tts.Communicate(text=text[:240], voice=voice, rate=rate, pitch=pitch)
            mp3_buffer = bytearray()
            async def collect_audio():
                async for chunk in communicate.stream():
                    if chunk.get("type") == "audio":
                        mp3_buffer.extend(chunk.get("data", b""))
            await asyncio.wait_for(collect_audio(), timeout=20)
            if not mp3_buffer:
                raise RuntimeError("Edge TTS returned no audio data")
            decoded = miniaudio.decode(bytes(mp3_buffer),
                output_format=miniaudio.SampleFormat.SIGNED16,
                nchannels=1, sample_rate=24000)
            pcm = decoded.samples
            if not pcm:
                raise RuntimeError("Edge TTS decoder returned empty PCM")
            out = io.BytesIO()
            with wave.open(out, "wb") as wav:
                wav.setnchannels(1); wav.setsampwidth(2); wav.setframerate(24000)
                wav.writeframes(pcm)
            return out.getvalue()
        except Exception as exc:
            last_error = exc
            log.warning("Edge TTS attempt %d/3 failed: %s", attempt + 1, type(exc).__name__)
            if attempt < 1:
                await asyncio.sleep(0.5)
    raise RuntimeError(f"Edge TTS failed after 3 attempts: {type(last_error).__name__}")


async def generate_sara_speech(text: str) -> bytes:
    """Generate the device contract: mono 24 kHz signed-16 WAV.

    Kokoro is SARA's preferred voice. Edge Neural TTS is the network fallback.
    OpenAI TTS is opt-in only because this deployment previously exhausted its quota.
    Provider cooldowns avoid repeatedly calling endpoints that have just failed.
    """
    clean_text = " ".join(str(text).split())[:240]
    if not clean_text:
        raise ValueError("Speech text is empty")

    loop = asyncio.get_running_loop()
    now = loop.time()
    providers = []
    if KOKORO_TTS_URL:
        providers.append(("kokoro", _kokoro_speech_wav, 300))
    providers.append(("edge", _edge_speech_wav, 60))
    if os.getenv("SARA_ENABLE_OPENAI_TTS", "false").strip().lower() in {"1", "true", "yes", "on"}:
        providers.append(("openai", openai_speech_wav, 600))

    failures = []
    for name, synthesize, cooldown_seconds in providers:
        retry_after = tts_provider_cooldowns.get(name, 0.0)
        if retry_after > now:
            log.warning("TTS provider skipped during cooldown: provider=%s remaining_seconds=%.0f",
                        name, retry_after - now)
            failures.append(name + ":cooldown")
            continue
        started = loop.time()
        try:
            log.info("TTS provider started: provider=%s chars=%d", name, len(clean_text))
            raw_audio = await synthesize(clean_text)
            # Normalize every provider to the ESP32's fixed 24 kHz mono PCM16 contract.
            wav_bytes = await asyncio.to_thread(_normalize_tts_wav, raw_audio, name)
            with wave.open(io.BytesIO(wav_bytes), "rb") as check:
                if (check.getnchannels(), check.getsampwidth(), check.getframerate()) != (1, 2, 24000):
                    raise RuntimeError("TTS normalization did not produce mono PCM16 at 24 kHz")
                if check.getnframes() <= 0:
                    raise RuntimeError("TTS provider returned an empty WAV")
            tts_provider_cooldowns.pop(name, None)
            log.info("TTS provider succeeded: provider=%s wav_bytes=%d elapsed_ms=%.0f",
                     name, len(wav_bytes), (loop.time() - started) * 1000)
            return wav_bytes
        except Exception as exc:
            tts_provider_cooldowns[name] = loop.time() + cooldown_seconds
            failures.append(name + ":" + type(exc).__name__)
            log.exception("TTS provider failed; cooling down provider=%s for %ds",
                          name, cooldown_seconds)

    raise RuntimeError("All enabled SARA TTS providers failed (" + ", ".join(failures) + ")")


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
    # Keep the original 16 kHz microphone samples for better Whisper accuracy.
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
    """Compatibility voice socket powered by SARA Brain; no Gemini Live session."""
    await ws.accept()
    if not DEVICE_AUTH_TOKEN:
        await ws.close(code=1011, reason="Device authentication is not configured")
        return
    try:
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

        await ws.send_json({
            "type": "live_ready",
            "model": "sara_brain",
            "provider": "sara_brain_http",
            "input_sample_rate": 16000,
            "output_sample_rate": 24000,
            "codec": "pcm_s16le",
            "vad": "device",
        })
        pcm_buffer = bytearray()
        upload_started = False
        max_live_pcm_bytes = 400_000  # 16 kHz mono s16le, up to 12.5 seconds.
        while True:
            packet = await ws.receive()
            if packet.get("type") == "websocket.disconnect":
                break

            if packet.get("bytes") is not None:
                chunk = packet["bytes"] or b""
                if len(pcm_buffer) + len(chunk) > max_live_pcm_bytes:
                    pcm_buffer.clear()
                    upload_started = False
                    await ws.send_json({
                        "type": "voice_error", "stage": "upload",
                        "message": "That was a little long. Please try a shorter question."
                    })
                    continue
                pcm_buffer.extend(chunk)
                continue

            raw = packet.get("text") or ""
            try:
                message = json.loads(raw)
            except json.JSONDecodeError:
                message = {"type": raw}
            msg_type = str(message.get("type", ""))

            if msg_type in ("audio_start", "live_audio_start"):
                pcm_buffer.clear()
                upload_started = True
                await ws.send_json({
                    "type": "audio_ready", "codec": "pcm_s16le",
                    "sample_rate": 16000, "provider": "sara_brain_http"
                })
                continue

            if msg_type in ("audio_end", "live_audio_end"):
                if not upload_started:
                    await ws.send_json({"type": "voice_error", "stage": "upload",
                                        "message": "No audio was received. Please try again."})
                    continue
                upload_started = False
                pcm_16k = bytes(pcm_buffer)
                pcm_buffer.clear()
                if len(pcm_16k) < 6000 or len(pcm_16k) % 2:
                    await ws.send_json({"type": "voice_error", "stage": "upload",
                                        "message": "I couldn't hear enough. Please try again."})
                    continue
                try:
                    log.info(
                        "SARA Brain voice turn received: input_bytes=%d sample_rate=16000 duration_ms=%.0f",
                        len(pcm_16k), len(pcm_16k) * 1000 / (16000 * 2),
                    )
                    await asyncio.wait_for(
                        process_pcm_utterance(ws, device_id, bytearray(pcm_16k), 16000),
                        timeout=VOICE_PROCESSING_TIMEOUT_SECONDS,
                    )
                except asyncio.TimeoutError:
                    log.warning("SARA Brain voice turn timed out for device=%s", device_id)
                    await ws.send_json({"type": "voice_error", "stage": "processing",
                                        "message": "Sara is taking too long. Please try again."})
                except Exception as exc:
                    log.exception("SARA Brain voice turn failed (%s)", type(exc).__name__)
                    await ws.send_json({"type": "voice_error", "stage": "processing",
                                        "message": "Sara couldn't process that just now. Please try again."})
                continue

            if msg_type in ("live_stop", "disconnect"):
                break
            if msg_type in ("live_ping", "ping"):
                await ws.send_json({"type": "live_pong"})
                continue
            if msg_type in ("chat", "companion_chat") and message.get("message"):
                text_in = str(message.get("message", ""))[:300]
                reply, track, mode = await make_ai_reply(text_in, device_id=device_id)
                await ws.send_json({"type": "voice_result", "transcript": text_in,
                                    "text": reply[:240], "mode": mode, "track": track})
                await send_pcm_stream(ws, device_id, reply, "sara_brain")
                await notify_parent(device_id, {"type": "child_message",
                    "transcript": text_in, "reply": reply[:240], "source": "device_voice"})
                continue
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        log.exception("SARA Brain voice WebSocket failed (%s)", type(exc).__name__)
        try:
            await ws.close(code=1011, reason="SARA voice session failed")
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
