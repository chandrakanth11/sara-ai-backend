---
title: SARA Free Brain
emoji: 🧠
colorFrom: blue
colorTo: purple
sdk: docker
app_port: 7860
pinned: false
---

# SARA Free Brain — CPU-only inference

This folder is a self-contained Docker Space for SARA's optional independent AI engine.

## Models

- **Chat:** `Qwen/Qwen2.5-0.5B-Instruct` — small instruction model, CPU inference.
- **Speech recognition:** `openai/whisper-tiny.en` — English transcription.
- **Speech generation:** `hexgrad/Kokoro-82M` — default female voice `af_heart`.

All three are loaded lazily on first use. The service does not store requests or log child audio/transcripts.

## Free deployment

1. Create a new Hugging Face Space and select **Docker**.
2. Select **CPU Basic / free hardware only**. Do not select a paid GPU or upgrade.
3. Copy the contents of this folder into the Space repository root (or push this folder's contents to that Space).
4. In Space Settings → Variables and secrets, add a strong secret named `SARA_BRAIN_API_KEY`.
5. Use the Space's public URL as `SARA_BRAIN_URL` in Render and set the exact same value for `SARA_BRAIN_API_KEY`.
6. Set Render `KOKORO_TTS_URL` to `https://YOUR-SPACE.hf.space/v1/audio/speech`, `KOKORO_TTS_MODEL=kokoro`, and `KOKORO_TTS_VOICE=af_heart`.

The free CPU Space can sleep when idle. Its first request after sleep may take a while because the container and model weights must load. CPU generation is slower than a GPU. Hugging Face may change free-tier limits; do not enable paid hardware. This is a free prototype, not a guaranteed 24/7 or emergency service.

## API

- `GET /health`
- `GET /v1/models`
- `POST /v1/chat/completions` (OpenAI-compatible JSON)
- `POST /v1/audio/transcriptions` (multipart WAV upload; English)
- `POST /v1/audio/speech` (OpenAI-compatible JSON; WAV response)

All inference endpoints accept an optional bearer token. When `SARA_BRAIN_API_KEY` is configured, every endpoint except `/health` requires it.

## Backend configuration

Render variables:

| Variable | Value |
| --- | --- |
| `SARA_BRAIN_URL` | `https://YOUR-SPACE.hf.space` |
| `SARA_BRAIN_API_KEY` | Same secret configured in the Space |
| `KOKORO_TTS_URL` | `https://YOUR-SPACE.hf.space/v1/audio/speech` |
| `KOKORO_TTS_MODEL` | `kokoro` |
| `KOKORO_TTS_VOICE` | `af_heart` |

Do not commit real secrets. Leave existing Gemini/OpenAI keys untouched; the backend tries SARA Brain first when configured and retains the existing providers as fallbacks. The ESP32 WebSocket protocol, SOS, GPS, DONE and routines are unchanged.
