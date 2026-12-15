---
title: SARA Kokoro TTS
emoji: 🗣️
colorFrom: pink
colorTo: purple
sdk: docker
app_port: 7860
pinned: false
license: apache-2.0
---

# SARA Kokoro TTS

A separate OpenAI-compatible speech endpoint for SARA AI, powered by Kokoro-82M.

## API

- `GET /health`
- `POST /v1/audio/speech`

Request body:

```json
{
  "model": "kokoro",
  "voice": "af_heart",
  "input": "Hello, I am Sara.",
  "response_format": "wav"
}
```

Returns WAV audio at 24 kHz, mono, PCM16. This matches the SARA backend's Kokoro adapter.

## Configuration

Set `SARA_KOKORO_API_KEY` as a Hugging Face Space secret to require bearer authentication. Leave it unset only for a private/testing deployment or when access is otherwise restricted.

The `af_heart` voice is a warm female voice, but it is American English rather than Indian English. Available Kokoro voices depend on the installed model package.
