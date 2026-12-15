"""Free CPU-only SARA inference service for a Hugging Face Docker Space.

Endpoints:
  GET  /health
  GET  /v1/models
  POST /v1/chat/completions
  POST /v1/audio/transcriptions
  POST /v1/audio/speech

Models are downloaded from their public model repositories on first use.
Set SARA_BRAIN_API_KEY as a Space secret and on Render to protect the endpoints.
"""
from __future__ import annotations

import io
import os
import time
import uuid
import threading
from typing import Any

import numpy as np
import soundfile as sf
from scipy.signal import resample_poly
import torch
from fastapi import FastAPI, UploadFile, File, Form, Header, HTTPException
from fastapi.responses import Response
from pydantic import BaseModel, Field
from transformers import AutoModelForCausalLM, AutoTokenizer, pipeline

APP_NAME = "SARA Free Brain"
CHAT_MODEL_ID = os.getenv("SARA_CHAT_MODEL", "Qwen/Qwen2.5-0.5B-Instruct")
WHISPER_MODEL_ID = os.getenv("SARA_WHISPER_MODEL", "openai/whisper-tiny.en")
KOKORO_VOICE = os.getenv("KOKORO_TTS_VOICE", "af_heart")
API_KEY = os.getenv("SARA_BRAIN_API_KEY", "").strip()
SYSTEM_POLICY = (
    "You are SARA, a gentle, patient, motherly-voiced companion for children aged 5 to 8. "
    "Speak in simple, warm English and usually use one or two short sentences. "
    "Never request a child's full name, address, school, phone number, passwords, photos, "
    "or other private information. Never encourage secrecy from parents or trusted adults. "
    "If a child mentions danger, injury, abuse, being lost, or feeling unsafe, calmly tell "
    "them to go to a trusted grown-up immediately. For immediate danger, tell them to ask "
    "a nearby adult to contact local emergency services. You are not an emergency service. "
    "Do not give instructions for dangerous activities, self-harm, weapons, or meeting strangers. "
    "Do not claim to see, hear, locate, or protect the child unless the device supplied that information."
)

app = FastAPI(title=APP_NAME, version="1.0.0")
_chat_lock = threading.Lock()
_whisper_lock = threading.Lock()
_tts_lock = threading.Lock()
_chat_tokenizer = None
_chat_model = None
_whisper = None
_kokoro = None


def _authorize(authorization: str | None):
    if not API_KEY:
        return
    supplied = ""
    if authorization and authorization.lower().startswith("bearer "):
        supplied = authorization[7:].strip()
    if not supplied or not __import__("hmac").compare_digest(supplied, API_KEY):
        raise HTTPException(status_code=401, detail="SARA Brain authorization required")


def _load_chat():
    global _chat_tokenizer, _chat_model
    if _chat_model is None:
        with _chat_lock:
            if _chat_model is None:
                torch.set_num_threads(max(1, min(2, os.cpu_count() or 2)))
                tokenizer = AutoTokenizer.from_pretrained(CHAT_MODEL_ID)
                model = AutoModelForCausalLM.from_pretrained(
                    CHAT_MODEL_ID,
                    torch_dtype=torch.float32,
                    low_cpu_mem_usage=True,
                )
                model.eval()
                _chat_tokenizer, _chat_model = tokenizer, model
    return _chat_tokenizer, _chat_model


def _chat_generate(messages: list[dict[str, str]], max_tokens: int) -> str:
    tokenizer, model = _load_chat()
    safe_messages = [{"role": "system", "content": SYSTEM_POLICY}]
    for item in messages[-8:]:
        role = str(item.get("role", "user"))
        if role not in {"user", "assistant"}:
            continue
        content = str(item.get("content", ""))[:5000]
        if content:
            safe_messages.append({"role": role, "content": content})
    if len(safe_messages) == 1:
        safe_messages.append({"role": "user", "content": "Hello, Sara."})
    prompt = tokenizer.apply_chat_template(
        safe_messages, tokenize=False, add_generation_prompt=True
    )
    inputs = tokenizer(prompt, return_tensors="pt", truncation=True, max_length=2048)
    with torch.inference_mode():
        output = model.generate(
            **inputs,
            max_new_tokens=max(24, min(int(max_tokens), 180)),
            do_sample=False,
            repetition_penalty=1.08,
            pad_token_id=tokenizer.eos_token_id,
        )
    generated = output[0][inputs["input_ids"].shape[1]:]
    return tokenizer.decode(generated, skip_special_tokens=True).strip()[:1000]


class ChatMessage(BaseModel):
    role: str = Field(min_length=1, max_length=20)
    content: str = Field(min_length=1, max_length=5000)


class ChatRequest(BaseModel):
    model: str = "sara-brain"
    messages: list[ChatMessage] = Field(min_length=1, max_length=8)
    max_tokens: int = Field(default=120, ge=24, le=180)
    temperature: float = Field(default=0.35, ge=0, le=1)


class SpeechRequest(BaseModel):
    model: str = "kokoro"
    input: str = Field(min_length=1, max_length=240)
    voice: str = KOKORO_VOICE
    response_format: str = "wav"
    speed: float = Field(default=1.0, ge=0.7, le=1.2)


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": APP_NAME,
        "chat_model": CHAT_MODEL_ID,
        "whisper_model": WHISPER_MODEL_ID,
        "tts_model": "hexgrad/Kokoro-82M",
        "runtime": "cpu",
    }


@app.get("/v1/models")
def models(authorization: str | None = Header(default=None)):
    _authorize(authorization)
    return {"object": "list", "data": [
        {"id": "sara-brain", "object": "model", "owned_by": "sara-ai"},
        {"id": "sara-whisper", "object": "model", "owned_by": "sara-ai"},
        {"id": "kokoro", "object": "model", "owned_by": "sara-ai"},
    ]}


@app.post("/v1/chat/completions")
def chat(body: ChatRequest, authorization: str | None = Header(default=None)):
    _authorize(authorization)
    try:
        content = _chat_generate(
            [m.model_dump() for m in body.messages], body.max_tokens
        )
    except Exception as exc:
        # Do not return model internals or prompts to callers.
        raise HTTPException(status_code=503, detail=f"Chat model unavailable ({type(exc).__name__})")
    if not content:
        raise HTTPException(status_code=503, detail="Chat model returned an empty response")
    return {
        "id": "chatcmpl-" + uuid.uuid4().hex,
        "object": "chat.completion",
        "created": int(time.time()),
        "model": "sara-brain",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": content},
            "finish_reason": "stop",
        }],
    }


def _load_whisper():
    global _whisper
    if _whisper is None:
        with _whisper_lock:
            if _whisper is None:
                torch.set_num_threads(max(1, min(2, os.cpu_count() or 2)))
                _whisper = pipeline(
                    "automatic-speech-recognition",
                    model=WHISPER_MODEL_ID,
                    device=-1,
                )
    return _whisper


@app.post("/v1/audio/transcriptions")
async def transcriptions(
    file: UploadFile = File(...),
    model: str = Form(default="sara-whisper"),
    language: str = Form(default="en"),
    authorization: str | None = Header(default=None),
):
    _authorize(authorization)
    if language.lower() not in {"en", "english"}:
        raise HTTPException(status_code=400, detail="This SARA build currently supports English only")
    raw = await file.read()
    if len(raw) < 1000 or len(raw) > 250_000:
        raise HTTPException(status_code=400, detail="Audio must be between 1 KB and 250 KB")
    try:
        samples, rate = sf.read(io.BytesIO(raw), dtype="float32")
        if samples.ndim == 2:
            samples = samples.mean(axis=1)
        if rate != 16000:
            divisor = np.gcd(int(rate), 16000)
            samples = resample_poly(samples, 16000 // divisor, int(rate) // divisor).astype(np.float32)
        recognizer = _load_whisper()
        result = await __import__("asyncio").to_thread(
            recognizer, {"raw": samples, "sampling_rate": 16000}
        )
        transcript = " ".join(str(result.get("text") or "").split())[:300]
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Speech recognition unavailable ({type(exc).__name__})")
    return {"text": transcript, "model": "sara-whisper"}


def _load_kokoro():
    global _kokoro
    if _kokoro is None:
        with _tts_lock:
            if _kokoro is None:
                from kokoro import KPipeline
                _kokoro = KPipeline(lang_code="a")
    return _kokoro


def _synthesize_kokoro(text: str, voice: str, speed: float) -> bytes:
    import soundfile as sf
    pipeline = _load_kokoro()
    chunks = []
    for _, _, audio in pipeline(text, voice=voice, speed=speed):
        if audio is None:
            continue
        if hasattr(audio, "detach"):
            audio = audio.detach().cpu().numpy()
        chunks.append(np.asarray(audio, dtype=np.float32).reshape(-1))
    if not chunks:
        raise RuntimeError("Kokoro returned no audio")
    combined = np.concatenate(chunks)
    output = io.BytesIO()
    sf.write(output, combined, 24000, format="WAV", subtype="PCM_16")
    return output.getvalue()


@app.post("/v1/audio/speech")
def speech(body: SpeechRequest, authorization: str | None = Header(default=None)):
    _authorize(authorization)
    if body.response_format.lower() != "wav":
        raise HTTPException(status_code=400, detail="Only WAV output is supported")
    try:
        audio = _synthesize_kokoro(
            " ".join(body.input.split())[:240], body.voice, body.speed
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Kokoro TTS unavailable ({type(exc).__name__})")
    return Response(content=audio, media_type="audio/wav")
