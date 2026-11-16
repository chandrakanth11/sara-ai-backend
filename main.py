import os
import json
import sqlite3
import asyncio
import logging
import wave
import io
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from contextlib import asynccontextmanager, contextmanager
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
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
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
TIMEZONE = ZoneInfo(os.getenv("SARA_TIMEZONE", "Asia/Kolkata"))
DB_PATH = os.getenv("SARA_DB_PATH", "sara_data.db")

TRACKS = {
    "welcome": 1, "reminder": 2, "celebration": 3, "sos": 4,
    "water": 5, "study": 6, "encouragement": 7, "retry": 8,
}
clients: dict[str, WebSocket] = {}
client_lock = asyncio.Lock()
scheduler_task = None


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


async def send_sara_action(device_id: str, reply: str, track: int, source: str, **extra):
    payload = {
        "type": "sara_action", "action": "play_track",
        "track": track, "text": reply, "source": source,
    }
    payload.update(extra)
    await deliver(device_id, payload)


async def respond_to_device_event(device_id: str, event: str, detail: str = ""):
    if event == "start":
        reply, track, mode = "Let's begin! You can do it, little star!", TRACKS["welcome"], "routine"
    elif event == "done":
        reply, track, mode = await make_ai_reply("I finished my task. Please celebrate with me.")
    elif event == "sos":
        reply, track, mode = "I heard you. Please go to a trusted grown-up now.", TRACKS["sos"], "safety"
    else:
        reply, track, mode = await make_ai_reply(detail or event)
    await send_sara_action(device_id, reply, track, "device_event", event=event, mode=mode)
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
    global scheduler_task
    init_db()
    scheduler_task = asyncio.create_task(scheduler_loop())
    yield
    if scheduler_task:
        scheduler_task.cancel()
        try:
            await scheduler_task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="Sara AI", version="3.0.0", lifespan=lifespan)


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
    return {"status": "ok", "service": "Sara AI", "version": "3.0.0"}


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
        "audio_input": "8kHz mono PCM WAV",
        "timezone": str(TIMEZONE),
        "track_map": TRACKS,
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
def get_routines():
    with db() as con:
        rows = con.execute("SELECT * FROM routines ORDER BY at_time,id").fetchall()
    return [{
        "id": r["id"], "title": r["title"], "time": r["at_time"],
        "prompt": r["prompt"], "track": r["track"],
        "days": json.loads(r["days"]), "enabled": bool(r["enabled"]),
    } for r in rows]


@app.post("/api/v1/routines")
def create_routine(req: RoutineRequest):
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
def update_routine(routine_id: int, req: RoutineRequest):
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
def delete_routine(routine_id: int):
    with db() as con:
        cur = con.execute("DELETE FROM routines WHERE id=?", (routine_id,))
        con.commit()
    if cur.rowcount == 0:
        raise HTTPException(404, "Routine not found")
    return {"ok": True}


@app.get("/api/v1/events")
def get_events(limit: int = 30):
    limit = max(1, min(limit, 100))
    with db() as con:
        rows = con.execute("SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    return [dict(row) for row in rows]


@app.post("/api/v1/chat")
async def chat(req: ChatRequest):
    reply, track, mode = await make_ai_reply(req.message)
    delivered = await send_sara_action(req.device_id, reply, track, "dashboard_chat", mode=mode)
    log_event(req.device_id, "dashboard_chat", req.message)
    return {
        "device_id": req.device_id, "reply": reply, "track": track, "mode": mode,
        "device_command_queued_or_sent": True, "device_connected": delivered,
    }


@app.websocket("/ws/voice/{device_id}")
async def device_ws(ws: WebSocket, device_id: str):
    await ws.accept()
    async with client_lock:
        clients[device_id] = ws
    log_event(device_id, "device_online", "WebSocket connected")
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
                await send_sara_action(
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

            if msg_type in ("device_event", "event"):
                event = str(data.get("event", "event"))[:50]
                detail = str(data.get("message", data.get("detail", "")))[:500]
                await respond_to_device_event(device_id, event, detail)
            elif msg_type == "chat" or data.get("message"):
                message = str(data.get("message", ""))[:500]
                reply, track, mode = await make_ai_reply(message)
                await send_sara_action(
                    device_id, reply, track, "device_chat", mode=mode
                )
                log_event(device_id, "device_chat", message)
            elif msg_type == "sensor":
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
