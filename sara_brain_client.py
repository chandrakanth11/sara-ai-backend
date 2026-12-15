"""HTTP client for the optional free SARA AI inference Space.

The Render app remains functional when SARA_BRAIN_URL is unset or the Space sleeps.
No child audio or transcript is logged by this module.
"""
import os
import httpx

SARA_BRAIN_URL = os.getenv("SARA_BRAIN_URL", "").strip().rstrip("/")
SARA_BRAIN_API_KEY = os.getenv("SARA_BRAIN_API_KEY", "").strip()


def _headers():
    headers = {"Accept": "application/json"}
    if SARA_BRAIN_API_KEY:
        headers["Authorization"] = f"Bearer {SARA_BRAIN_API_KEY}"
    return headers


async def sara_brain_chat(prompt: str, max_tokens: int = 140) -> str:
    if not SARA_BRAIN_URL:
        raise RuntimeError("SARA_BRAIN_URL is not configured")
    payload = {
        "model": "sara-brain",
        "messages": [{"role": "user", "content": str(prompt)[:5000]}],
        "max_tokens": max(24, min(int(max_tokens), 180)),
        "temperature": 0.35,
    }
    timeout = httpx.Timeout(90.0, connect=15.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.post(
            SARA_BRAIN_URL + "/v1/chat/completions",
            headers=_headers(),
            json=payload,
        )
    response.raise_for_status()
    data = response.json()
    choices = data.get("choices") or []
    message = (choices[0].get("message") or {}) if choices else {}
    result = " ".join(str(message.get("content") or "").split())[:1000]
    if not result:
        raise RuntimeError("SARA Brain returned an empty response")
    return result


async def sara_brain_transcribe(wav_bytes: bytes) -> str:
    if not SARA_BRAIN_URL:
        raise RuntimeError("SARA_BRAIN_URL is not configured")
    headers = _headers()
    files = {"file": ("sara-voice.wav", wav_bytes, "audio/wav")}
    data = {"model": "sara-whisper", "language": "en"}
    timeout = httpx.Timeout(90.0, connect=15.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.post(
            SARA_BRAIN_URL + "/v1/audio/transcriptions",
            headers=headers,
            data=data,
            files=files,
        )
    response.raise_for_status()
    transcript = " ".join(str(response.json().get("text") or "").split())[:300]
    if not transcript:
        raise RuntimeError("SARA Whisper returned an empty transcript")
    return transcript
