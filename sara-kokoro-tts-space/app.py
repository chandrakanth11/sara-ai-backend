import io
import os
import threading
from typing import Optional

import numpy as np
import soundfile as sf
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import Response
from pydantic import BaseModel, Field
from kokoro import KPipeline

app = FastAPI(title="SARA Kokoro TTS", version="1.0.0")

_pipeline: Optional[KPipeline] = None
_pipeline_lock = threading.Lock()
_generation_lock = threading.Lock()
API_KEY = os.getenv("SARA_KOKORO_API_KEY", "").strip()
DEFAULT_VOICE = os.getenv("KOKORO_DEFAULT_VOICE", "af_heart").strip() or "af_heart"


class SpeechRequest(BaseModel):
    model: str = "kokoro"
    voice: str = DEFAULT_VOICE
    input: str = Field(min_length=1, max_length=240)
    response_format: str = "wav"
    speed: float = Field(default=1.0, ge=0.5, le=2.0)


def get_pipeline() -> KPipeline:
    global _pipeline
    if _pipeline is None:
        with _pipeline_lock:
            if _pipeline is None:
                # 'a' selects American English. Kokoro's af_* voices are female.
                _pipeline = KPipeline(lang_code="a")
    return _pipeline


@app.get("/health")
def health():
    return {"ok": True, "service": "sara-kokoro-tts", "engine": "kokoro-82m"}


@app.post("/v1/audio/speech")
def speech(
    request: SpeechRequest,
    authorization: Optional[str] = Header(default=None),
):
    if API_KEY:
        expected = f"Bearer {API_KEY}"
        if authorization != expected:
            raise HTTPException(status_code=401, detail="Invalid bearer token")

    text = " ".join(request.input.split()).strip()
    if not text:
        raise HTTPException(status_code=400, detail="input is empty")
    if request.response_format.lower() not in ("wav", "wave"):
        raise HTTPException(status_code=400, detail="Only WAV output is supported")

    voice = request.voice.strip() or DEFAULT_VOICE
    if not voice.startswith("af_"):
        raise HTTPException(
            status_code=400,
            detail="This Space is configured for American English female af_* voices",
        )

    try:
        pipeline = get_pipeline()
        chunks = []
        # Serialize inference to keep CPU/RAM usage predictable on free CPU hosting.
        with _generation_lock:
            for _, _, audio in pipeline(text, voice=voice, speed=request.speed):
                if audio is not None:
                    chunk = np.asarray(audio, dtype=np.float32).reshape(-1)
                    if chunk.size:
                        chunks.append(chunk)
        if not chunks:
            raise RuntimeError("Kokoro returned no audio")
        samples = np.concatenate(chunks)
        output = io.BytesIO()
        sf.write(output, samples, 24000, format="WAV", subtype="PCM_16")
        return Response(
            content=output.getvalue(),
            media_type="audio/wav",
            headers={"Cache-Control": "no-store"},
        )
    except HTTPException:
        raise
    except Exception as exc:
        # Avoid exposing internal paths or secrets in HTTP responses.
        raise HTTPException(status_code=500, detail=f"TTS generation failed: {type(exc).__name__}") from exc
