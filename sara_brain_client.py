"""SARA Brain chat client and SARA-owned local Whisper speech recognizer.

Chat stays on the existing Gradio SARA Brain Space. Speech recognition is
performed locally by faster-whisper on the Render service; no Gemini or
OpenAI transcription API is called.
"""
import asyncio
import json
import logging
import os
import threading
import time
import wave

import httpx
import numpy as np

log = logging.getLogger("sara-ai")

SARA_BRAIN_URL = os.getenv("SARA_BRAIN_URL", "").strip().rstrip("/")
SARA_BRAIN_API_KEY = os.getenv("SARA_BRAIN_API_KEY", "").strip()
SARA_BRAIN_API_NAME = os.getenv("SARA_BRAIN_API_NAME", "sara_reply").strip().strip("/")

SARA_STT_MODEL = os.getenv("SARA_STT_MODEL", "tiny.en").strip()
SARA_STT_CPU_THREADS = max(1, min(4, int(os.getenv("SARA_STT_CPU_THREADS", "2"))))
SARA_STT_TIMEOUT_SECONDS = max(10, min(55, int(os.getenv("SARA_STT_TIMEOUT_SECONDS", "45"))))

_whisper_model = None
_whisper_model_lock = threading.Lock()
_whisper_inference_lock = threading.Lock()


def _headers():
    headers = {"Accept": "application/json"}
    if SARA_BRAIN_API_KEY:
        headers["X-HF-Authorization"] = f"Bearer {SARA_BRAIN_API_KEY}"
    return headers


async def sara_brain_chat(prompt: str, max_tokens: int = 140) -> str:
    """Call the Gradio SARA Brain ChatInterface and parse its SSE completion."""
    if not SARA_BRAIN_URL:
        raise RuntimeError("SARA_BRAIN_URL is not configured")

    payload = {"data": [str(prompt)[:5000], []]}
    timeout = httpx.Timeout(120.0, connect=20.0)
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
        start = await client.post(
            f"{SARA_BRAIN_URL}/gradio_api/call/{SARA_BRAIN_API_NAME}",
            headers={**_headers(), "Content-Type": "application/json"},
            json=payload,
        )
        start.raise_for_status()
        event_id = str(start.json().get("event_id") or "").strip()
        if not event_id:
            raise RuntimeError("SARA Brain Gradio API did not return an event_id")
        result = await client.get(
            f"{SARA_BRAIN_URL}/gradio_api/call/{SARA_BRAIN_API_NAME}/{event_id}",
            headers={**_headers(), "Accept": "text/event-stream"},
        )
        result.raise_for_status()

    completed_data = None
    current_event = ""
    for line in result.text.splitlines():
        if line.startswith("event:"):
            current_event = line[6:].strip()
            continue
        if not line.startswith("data:"):
            continue
        raw_data = line[5:].strip()
        if not raw_data:
            continue
        try:
            parsed = json.loads(raw_data)
        except json.JSONDecodeError:
            continue
        if current_event == "error":
            raise RuntimeError("SARA Brain Gradio inference failed")
        if current_event == "complete":
            completed_data = parsed

    if not isinstance(completed_data, list) or not completed_data:
        raise RuntimeError("SARA Brain Gradio API returned no completed output")

    candidates = []

    def collect(value):
        if isinstance(value, str):
            if value.strip():
                candidates.append(value.strip())
        elif isinstance(value, dict):
            if value.get("role") == "assistant":
                collect(value.get("content"))
            elif "text" in value:
                collect(value.get("text"))
            elif "content" in value:
                collect(value.get("content"))
        elif isinstance(value, list):
            for item in value:
                collect(item)

    collect(completed_data)
    result_text = " ".join(candidates[-1].split())[:1000] if candidates else ""
    if not result_text:
        raise RuntimeError("SARA Brain returned no assistant text")
    return result_text


def _get_whisper_model():
    """Load one quantized CPU Whisper model lazily and reuse it across turns."""
    global _whisper_model
    if _whisper_model is not None:
        return _whisper_model
    with _whisper_model_lock:
        if _whisper_model is None:
            from faster_whisper import WhisperModel
            log.info(
                "SARA Whisper loading: model=%s device=cpu compute_type=int8",
                SARA_STT_MODEL,
            )
            _whisper_model = WhisperModel(
                SARA_STT_MODEL,
                device="cpu",
                compute_type="int8",
                cpu_threads=SARA_STT_CPU_THREADS,
                num_workers=1,
            )
            log.info("SARA Whisper model loaded: model=%s", SARA_STT_MODEL)
    return _whisper_model


def _wav_to_16khz_float32(wav_bytes: bytes) -> np.ndarray:
    """Decode PCM WAV with stdlib wave and resample without PyAV/FFmpeg."""
    with wave.open(__import__("io").BytesIO(wav_bytes), "rb") as source:
        channels = source.getnchannels()
        sample_width = source.getsampwidth()
        sample_rate = source.getframerate()
        frames = source.readframes(source.getnframes())

    if channels != 1 or sample_width != 2 or sample_rate not in (8000, 16000):
        raise ValueError(
            f"Unsupported WAV format: channels={channels}, width={sample_width}, rate={sample_rate}"
        )
    audio = np.frombuffer(frames, dtype="<i2").astype(np.float32) / 32768.0
    if audio.size == 0:
        return audio
    if sample_rate == 8000:
        # Whisper expects 16 kHz mono float32. Linear interpolation is sufficient
        # for this speech path and avoids the incompatible PyAV decoder entirely.
        output_length = audio.size * 2
        old_positions = np.arange(audio.size, dtype=np.float32)
        new_positions = np.arange(output_length, dtype=np.float32) / 2.0
        audio = np.interp(new_positions, old_positions, audio).astype(np.float32)
    return np.ascontiguousarray(audio, dtype=np.float32)


def _transcribe_sync(wav_bytes: bytes) -> str:
    """Run Whisper on an in-memory PCM WAV; no audio is written to disk."""
    started = time.monotonic()
    audio = _wav_to_16khz_float32(wav_bytes)
    if audio.size < 1600:
        return ""
    with _whisper_inference_lock:
        model = _get_whisper_model()
        # Reject long low-level room-noise sections that cause repeated
        # hallucinated phrases in tiny.en on quiet wearable microphone audio.
        segments, info = model.transcribe(
            audio,
            language="en",
            beam_size=2,
            best_of=1,
            temperature=0.0,
            condition_on_previous_text=False,
            vad_filter=True,
            vad_parameters={
                "threshold": 0.45,
                "min_speech_duration_ms": 180,
                "min_silence_duration_ms": 350,
                "speech_pad_ms": 180,
            },
            no_speech_threshold=0.65,
            log_prob_threshold=-1.0,
            compression_ratio_threshold=2.4,
            word_timestamps=False,
        )
        transcript = " ".join(segment.text.strip() for segment in segments).strip()
    transcript = " ".join(transcript.split())[:300]
    log.info(
        "SARA Whisper completed: model=%s language=%s duration_ms=%.0f "
        "elapsed_ms=%.0f transcript=%s",
        SARA_STT_MODEL,
        getattr(info, "language", "en"),
        audio.size * 1000 / 16000,
        (time.monotonic() - started) * 1000,
        bool(transcript),
    )
    return transcript


async def sara_brain_transcribe(wav_bytes: bytes) -> str:
    """Try SARA-owned Whisper STT; return empty on failure so main.py can use fallbacks."""
    if not wav_bytes or len(wav_bytes) < 1000:
        log.warning("SARA Whisper skipped: empty or too-short WAV")
        return ""
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(_transcribe_sync, wav_bytes),
            timeout=SARA_STT_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        log.error("SARA Whisper timed out after %ds", SARA_STT_TIMEOUT_SECONDS)
    except Exception as exc:
        log.exception("SARA Whisper failed; caller may use its configured STT fallback: %s", type(exc).__name__)
    return ""
