
import os
import json
from datetime import datetime, timezone
from typing import Dict, Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from google import genai
from google.genai import types

app = FastAPI(title="Sara AI API", version="1.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"]
)

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.8-flash")
DEVICE_ID = os.getenv("DEVICE_ID", "ESP32_001")

latest: Dict[str, Any] = {}
clients: Dict[str, WebSocket] = {}

class ChatRequest(BaseModel):
    message: str
    device_id: str = DEVICE_ID

class DeviceEvent(BaseModel):
    event: str
    device_id: str = DEVICE_ID
    value: Any = None

@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "Sara AI",
        "version": "1.1.0"
    }

@app.get("/", response_class=HTMLResponse)
def home():
    with open("static/index.html", encoding="utf-8") as f:
        return f.read()

@app.get("/api/v1/config")
def config():
    return {
        "device_id": DEVICE_ID,
        "websocket_path": f"/ws/voice/{DEVICE_ID}",
        "ai_enabled": bool(GEMINI_API_KEY),
        "ai_provider": "Google Gemini"
    }

@app.get("/api/v1/status/{device_id}")
def status(device_id: str):
    return latest.get(
        device_id,
        {
            "device_id": device_id,
            "connected": device_id in clients,
            "last_seen": None
        }
    )

@app.post("/api/v1/chat")
async def chat(req: ChatRequest):
    reply = None
    mode = "fallback"

    if GEMINI_API_KEY:
        try:
            client = genai.Client(api_key=GEMINI_API_KEY)

            result = client.models.generate_content(
                model=GEMINI_MODEL,
                contents=req.message,
                config=types.GenerateContentConfig(
                    system_instruction=(
                        "You are Sara, a gentle, caring and encouraging "
                        "female routine companion for children aged 5 to 8. "
                        "Speak in simple, friendly English. Be warm and "
                        "motherly. Keep replies short and easy to understand. "
                        "Encourage healthy routines, water breaks, studying, "
                        "sleep and good habits. Never ask a child to share "
                        "private information. For emergencies, tell the "
                        "child to contact a trusted adult. You are not an "
                        "emergency service."
                    ),
                    max_output_tokens=150,
                    temperature=0.7
                )
            )

            reply = result.text
            if reply:
                mode = "gemini"

        except Exception as exc:
            print("Gemini request failed:", type(exc).__name__)

    if not reply:
        msg = req.message.lower()

        if any(x in msg for x in ["hello", "hi", "hey"]):
            reply = "Hello, little star! I am Sara. What shall we do next?"
        elif "water" in msg:
            reply = "Great idea! Take a few sips of water. Your body will thank you!"
        elif "study" in msg or "homework" in msg:
            reply = "Let us do one small task at a time. You can do it!"
        elif "done" in msg:
            reply = "Wonderful work! I am proud of your effort. Keep shining!"
        else:
            reply = "I am here with you. Tell me what you would like help with."

    return {
        "device_id": req.device_id,
        "reply": reply,
        "mode": mode
    }

@app.post("/api/v1/device/event")
async def device_event(event: DeviceEvent):
    latest[event.device_id] = {
        "device_id": event.device_id,
        "connected": event.device_id in clients,
        "event": event.event,
        "value": event.value,
        "last_seen": datetime.now(timezone.utc).isoformat()
    }

    return {"ok": True, "message": "Event received"}

@app.websocket("/ws/voice/{device_id}")
async def device_ws(ws: WebSocket, device_id: str):
    await ws.accept()
    clients[device_id] = ws

    latest[device_id] = {
        "device_id": device_id,
        "connected": True,
        "last_seen": datetime.now(timezone.utc).isoformat()
    }

    try:
        await ws.send_json({
            "type": "connected",
            "device_id": device_id,
            "message": "Sara AI connected"
        })

        while True:
            raw = await ws.receive_text()

            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                data = {"type": "text", "message": raw}

            latest[device_id] = {
                "device_id": device_id,
                "connected": True,
                "last_seen": datetime.now(timezone.utc).isoformat(),
                "last_event": data
            }

            if data.get("type") == "chat" or data.get("message"):
                result = await chat(
                    ChatRequest(
                        message=str(data.get("message", "")),
                        device_id=device_id
                    )
                )

                await ws.send_json({
                    "type": "reply",
                    "text": result["reply"],
                    "mode": result["mode"]
                })
            else:
                await ws.send_json({
                    "type": "ack",
                    "message": "Event received"
                })

    except WebSocketDisconnect:
        pass

    finally:
        if clients.get(device_id) is ws:
            clients.pop(device_id, None)

        if device_id in latest:
            latest[device_id]["connected"] = False
