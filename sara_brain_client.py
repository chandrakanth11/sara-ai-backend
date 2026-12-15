"""HTTP client for the existing public Gradio SARA AI Brain Space.

The Space exposes ChatInterface(api_name="sara_reply"), not OpenAI-compatible
/v1 endpoints. Render calls the Gradio queue API and reads its SSE completion.
The Render app remains functional when the Space sleeps or is unavailable.
"""
import json
import os

import httpx

SARA_BRAIN_URL = os.getenv("SARA_BRAIN_URL", "").strip().rstrip("/")
SARA_BRAIN_API_KEY = os.getenv("SARA_BRAIN_API_KEY", "").strip()
SARA_BRAIN_API_NAME = os.getenv("SARA_BRAIN_API_NAME", "sara_reply").strip().strip("/")


def _headers():
    headers = {"Accept": "application/json"}
    if SARA_BRAIN_API_KEY:
        # Hugging Face uses this header to attribute ZeroGPU calls to the
        # authenticated caller's quota without exposing the token to the app.
        headers["X-HF-Authorization"] = f"Bearer {SARA_BRAIN_API_KEY}"
    return headers


async def sara_brain_chat(prompt: str, max_tokens: int = 140) -> str:
    """Call Gradio ChatInterface using its queued API and parse the final SSE event."""
    if not SARA_BRAIN_URL:
        raise RuntimeError("SARA_BRAIN_URL is not configured")

    # The Space's ChatInterface accepts (message, history). Render already
    # supplies the conversation context inside prompt, so start with empty history.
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
    # ChatInterface's public API can return [api_response, chatbot_state].
    # Extract the newest assistant message rather than assuming element zero
    # is a plain string across Gradio versions.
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


async def sara_brain_transcribe(wav_bytes: bytes) -> str:
    """This Space currently exposes text chat only; let Render try its STT fallbacks."""
    raise RuntimeError("SARA Brain Space has no audio transcription endpoint yet")
