# SARA AI / SARA Guardian

Single-service FastAPI deployment. The same Render service serves the admin dashboard, parent portal, ESP32 API, Gemini chat and TTS test endpoint.

## Automatic AI provider failover (Gemini primary + OpenAI secondary)

The backend keeps SARA's device protocol, parent controls, routine logic and child-facing policy in this repository. Model providers are interchangeable engines behind that application layer.

For voice turns and text chat:
1. Gemini is attempted first when `GEMINI_API_KEY` is configured.
2. If Gemini fails (including an exhausted daily quota), the backend switches to OpenAI when `OPENAI_API_KEY` is configured.
3. If both providers fail, SARA returns a short deterministic offline-safe response where possible.
4. Speech output uses Gemini TTS first and OpenAI TTS as the secondary provider. The ESP32 protocol and GPIO wiring do not change.

### Render environment variables

Keep all keys in Render → Environment. Never commit real keys to GitHub or put them in firmware.

| Variable | Suggested value | Required |
| --- | --- | --- |
| `GEMINI_API_KEY` | Your Google AI Studio API key | Optional if OpenAI is configured |
| `GEMINI_MODEL` | `gemini-3.8-flash` (or a model enabled for your Google project) | When using Gemini |
| `SARA_TTS_MODEL` | `gemini-3.8-flash-tts` | When using Gemini TTS |
| `SARA_TTS_VOICE` | `Kore` | No |
| `OPENAI_API_KEY` | Your OpenAI API key with API billing enabled | Optional if Gemini is configured |
| `OPENAI_CHAT_MODEL` | `gpt-4o-mini` | When using OpenAI fallback |
| `OPENAI_STT_MODEL` | `gpt-4o-mini-transcribe` | When using OpenAI voice fallback |
| `OPENAI_TTS_MODEL` | `gpt-4o-mini-tts` | When using OpenAI speech fallback |
| `OPENAI_TTS_VOICE` | `coral` | No |

At least one provider must be configured for hosted AI. Configure **both** to enable automatic failover. OpenAI API usage is separately billed; a ChatGPT subscription does not include API credits. Provider fallback is not offline inference and still requires internet connectivity.

### Failover privacy and child-safety notes

- When Gemini fails and OpenAI is enabled, the child's current audio recording is sent to OpenAI's transcription endpoint; the resulting transcript may then be sent to OpenAI chat. Text and generated speech requests also go to the selected provider.
- Obtain the required parent/guardian consent and review each provider's current data-use, retention and regional-processing terms before enabling this for children.
- Do not put child names, addresses, school details, phone numbers or other identifying details in prompts. The current voice pipeline does not persist raw microphone recordings or transcripts in its event history.
- The physical SOS event path remains separate from model availability. Do not rely on an AI model or this prototype as the only emergency or child-supervision system.
- Logs record provider names, stage and error class/status; API keys are not logged.

### Failover verification

After Render deploys, make a short test voice turn and inspect logs:
- `Voice understanding request` followed by either Gemini success or `Gemini audio understanding failed; trying secondary STT`.
- `OpenAI transcription succeeded` confirms secondary speech recognition.
- `Primary TTS succeeded: provider=gemini` or `OpenAI TTS audio generated` confirms which speech engine generated the WAV.
- `TTS WebSocket binary delivery completed` confirms backend transmission, not that the ESP32 amplifier physically played the sound.

## Routes

- `/` — SARA Guardian admin dashboard
- `/parent` — Parent portal
- `/health` — health check
- `/openapi.json` — API schema

## Deploy to Render

1. Replace the files in your GitHub repository with the contents of this ZIP.
2. Commit and push to the branch connected to Render.
3. In Render → your `sara-ai-backend` service → Environment, set:
   - `PARENT_DASHBOARD_TOKEN`: a long, unique admin master token (at least 32 random characters recommended).
   - `GEMINI_API_KEY`: your Google Gemini API key.
   - `GEMINI_MODEL`: keep your currently working chat model value.
   - `DEVICE_ID`: `ESP32_001` unless your firmware uses a different ID.
   - `DEVICE_AUTH_TOKEN`: set the same secret used by the ESP32 if device authentication is enabled.
   - `SARA_TIMEZONE`: `Asia/Kolkata`.
   - `SARA_TTS_MODEL`: `gemini-3.8-flash-tts`.
   - `SARA_TTS_VOICE`: `Kore`.
4. Keep all existing Twilio environment variables if you have configured SMS/WhatsApp. Do not paste secrets into GitHub.
5. Wait for the Render deployment to finish.

## Verify after deployment

Open these URLs:

- `https://YOUR-SERVICE.onrender.com/health` → should return `{"status":"ok",...}`
- `https://YOUR-SERVICE.onrender.com/` → admin login
- `https://YOUR-SERVICE.onrender.com/parent` → parent registration/login page
- `https://YOUR-SERVICE.onrender.com/openapi.json` → should include `/api/v1/parent/login`, `/api/v1/parent/account/login`, `/api/v1/admin/overview` and device pairing routes.

Sign in to the admin page using `PARENT_DASHBOARD_TOKEN`. From Admin controls, generate a one-time pairing code for `ESP32_001`. A parent first creates an account at `/parent`, signs in, then enters that pairing code to link the wearable.

## Important notes

- Parent passwords are stored as PBKDF2-HMAC-SHA256 hashes. Session cookies are HttpOnly, Secure and SameSite=Lax.
- Parent account registration is open on the parent portal. Share device pairing codes only with the intended parent; each code expires after 30 minutes and can be used once.
- The SQLite database stores parent accounts, sessions, pairing codes, routines, events and location history. Render's ephemeral filesystem can lose SQLite data after restarts/redeploys. For persistent production use, attach a persistent disk and set `SARA_DB_PATH` to a path on that disk, or migrate to managed PostgreSQL.
- Free Render services may sleep. Do not rely on this prototype as the sole emergency notification or child-safety system.
- The current release adds chunked PCM WebSocket transport between the ESP32 and backend; see the protocol section below.
- Use `SARA_AI_ESP32_LIVE_STREAMING.ino` for the current no-DFPlayer audio path. Older V2/V3 DFPlayer firmware files in this archive are retained as historical references only; do not flash them for this build.


## Time-based routine completion (v4.1)

- Parent routine times are interpreted by the backend using `SARA_TIMEZONE`; keep this set to `Asia/Kolkata` for Indian Standard Time.
- At the scheduled IST minute, the backend creates one unique routine-run record and sends its routine ID, run ID and reminder text to the wearable.
- The current streaming firmware speaks reminder text through generated TTS over the WebSocket; it does not use local MP3 tracks.
- The physical DONE button does not play a fixed MP3. It submits the active routine ID and run ID. The backend marks that exact occurrence completed and acknowledges it.
- After the acknowledgement, the wearable clears the active routine and waits for the next scheduled routine. Pressing DONE when no routine is active does nothing except show a status message.
- Parent Portal → Routine completion progress shows queued, delivered and completed routine occurrences.
- MP3 files and SD-card track numbering are not required for the current streaming firmware. SOS remains a separate event and is not dependent on voice generation.

The backend's SQLite database must be persistent on Render for reliable routine and completion history. Set `SARA_DB_PATH` to a file on the service's persistent disk.


## SARA AI V3 Phase 3 companion features (backend + parent portal)

This build adds:
- Parent-controlled enable/disable switches for AI conversations, learning and mood check-ins.
- Learning activity types: maths, English, general knowledge, short stories and quizzes; levels: easy, medium and challenge.
- Voluntary mood check-ins: happy, sad, tired, worried and angry.
- Offline command response mapping for `hello`, `repeat`, `help`, `what next`, `water`, `study`, `stop` and `sos`.
- Parent Portal history panels for mood check-ins and learning activity.
- Privacy-first logging: the new companion WebSocket path does not persist raw child conversation text or microphone audio.

### New parent APIs

All require a valid signed-in parent session and ownership of the linked wearable:
- `GET /api/v1/parent/devices/{device_id}/companion/settings`
- `PUT /api/v1/parent/devices/{device_id}/companion/settings`
- `GET /api/v1/parent/devices/{device_id}/companion/moods`
- `GET /api/v1/parent/devices/{device_id}/companion/learning`

### ESP32 WebSocket message protocol

Send JSON text frames to the already authenticated `/ws/voice/{device_id}` connection:
- `{"type":"companion_chat","message":"Hello Sara"}`
- `{"type":"learning_request","activity":"maths","level":"easy","question":""}`
- `{"type":"mood_checkin","mood":"happy"}`
- `{"type":"offline_command","command":"water"}`

The backend responds with `sara_text` metadata and chunked PCM audio when TTS is configured. Mood check-ins receive a `mood_ack` message. Keep the physical SOS button path separate and higher priority.

### Important hardware / offline limitation

The complete bundle includes the replacement ESP32 `.ino` firmware. It implements the companion message paths, OLED response/status display, routine completion handshake and local button shortcuts. The MAX4466 is an analog microphone, not an offline speech-recognition processor. True offline spoken keyword recognition requires a suitable on-device speech-recognition implementation/model or additional hardware. Existing local MP3 playback and physical buttons work offline.

The current build does not use DFPlayer. Gemini-generated speech is sent to the ESP32 as binary PCM chunks over the authenticated WebSocket. The classic ESP32 internal DAC is low fidelity; this is a compact prototype audio path.

### Child safety and privacy

Mood check-ins are voluntary and must not be treated as diagnosis or inferred automatically from voice. Keep SOS independent from Gemini availability. A child reporting danger, injury or fear should be directed to a trusted adult and the physical SOS path. Parent controls do not replace adult supervision. For production use, retain consent and data-retention controls and use persistent database storage.


## Firmware companion behavior

Use `SARA_AI_ESP32_LIVE_STREAMING.ino` for this build. It preserves the current GPIO assignments, routine completion handshake, GPS/sensor telemetry and dedicated SOS button without local MP3 playback. The OLED is restricted to Sara response/status text and battery status; sensor and GPS readings remain on the backend/parent dashboard.

With the existing START push-to-talk flow, say an explicit request such as:
- "Sara, I feel happy" (or sad, tired, worried, angry) to voluntarily save a mood check-in.
- "Teach me maths", "Let's learn English", "Quiz me", "Tell me a story" or "Teach me general knowledge" to start a learning activity.
- Other requests continue through the general Sara conversation path.

When the device is offline, START becomes a local MP3 shortcut:
- 1 tap: welcome track 1
- 2 taps: water track 5
- 3 taps: study track 6
- Hold: repeat the last local track (SOS track 32 is intentionally not repeated)

These are button shortcuts, not offline speech recognition. The backend still handles parent-created schedule timing; the wearable can play an already-delivered local MP3 reminder while disconnected, but this firmware does not independently trigger the full parent timetable offline. A DONE request for an active routine is saved in ESP32 Preferences and retried after reconnect. SOS is also queued persistently with a stable alert ID until the backend acknowledges it. True offline spoken-word recognition and fully offline parent timetable execution are separate engineering steps.


## Current ESP32 pin map in the V3 firmware

- OLED / ADS1115 / MPU6050 I²C: SDA GPIO21, SCL GPIO22
- GPS UART: ESP32 RX GPIO18, TX GPIO19
- DFPlayer UART: ESP32 RX GPIO26, TX GPIO25 (TX25 to DFPlayer RX through 1 kΩ); BUSY GPIO4
- MAX4466 OUT: GPIO34
- START GPIO33, SOS GPIO27, DONE GPIO32 (active LOW, `INPUT_PULLUP`)
- Status LED GPIO2

Check these against the physical soldering before uploading. The saved V2 firmware in the Library used DFPlayer GPIO16/17; this V3 replacement uses the later RX26/TX25 wiring target recorded for the current build.


## OLED and battery measurement note

The OLED shows only SARA AI, the current response/status and a battery percentage field. The firmware displays `--%` until a safe battery-voltage sensing divider is physically installed and its ADC input is configured. Do not connect a 3.7–4.2 V LiPo directly to an ESP32 ADC pin; the current hardware list does not specify a safe battery-sense divider, and capacitors alone cannot provide a battery-voltage measurement. GPS, MPU6050, ADS1115 and microphone telemetry are sent to the backend rather than shown on the OLED.


## DFPlayer one-shot / idle-silence policy (V3.2)

- DFPlayer loop-all mode is explicitly disabled during initialization and before each track command. Firmware uses one-shot `playMp3Folder()` playback; it does not call loop/loop-folder APIs.
- `/MP3/0001.mp3` is reserved for the power-on welcome and plays once per boot. Repeated welcome commands are ignored for the remainder of that boot.
- With no scheduled routine, AI command or button event, the DFPlayer remains silent.
- Scheduled routine audio is played once per unique routine run; the run ID is persisted to suppress duplicate delivery.
- SOS uses `/MP3/0032.mp3` as a one-shot event.
- Offline START tap shortcuts no longer replay the welcome track: 1 tap = water (track 5), 2 taps = study (track 6), 3 taps = encouragement (track 7), 4+ taps = retry (track 8). Holding START repeats the last non-SOS track.
- Track 1 may still be listed by a backend response, but the firmware suppresses it after the startup welcome has played.

## Chunked ESP32 voice transport (new)

The authenticated `/ws/voice/{device_id}` socket now supports a chunked PCM turn protocol:

1. ESP32 sends JSON `{"type":"audio_start","codec":"pcm_s16le","sample_rate":8000,"channels":1}`.
2. ESP32 sends raw little-endian signed 16-bit mono PCM as WebSocket binary frames while sampling the MAX4466 microphone.
3. ESP32 sends JSON `{"type":"audio_end"}` when the push-to-talk utterance ends.
4. The backend wraps the PCM as WAV for the existing speech recognizer, routes the transcript through Sara, and sends `audio_start` metadata followed by binary PCM chunks and an `audio_end` marker. TTS output is mono signed 16-bit PCM at the rate reported in `audio_start` (the supplied ESP32 sketch is configured for 24 kHz playback).

The supplied `SARA_AI_ESP32_LIVE_STREAMING.ino` sends microphone samples in 256-sample chunks during its 3-second push-to-talk capture and plays returned binary PCM frames through the classic ESP32 DAC on GPIO25. It has no DFPlayer or SD-card dependency. START remains push-to-talk; SOS and DONE remain separate physical controls.

**Important capability boundary:** this release streams microphone and speaker *transport* in chunks, but speech recognition and response generation are still turn-based: the backend starts understanding after `audio_end`, and TTS is synthesized for the response before its audio chunks are sent. It is not yet full-duplex barge-in, continuous wake-word listening, or token-by-token live speech synthesis. The 3-second push-to-talk limit and 8 kHz recognizer are retained for this first compatible release. Do not describe it as fully Alexa-equivalent.

### Audio setup

Set `GEMINI_API_KEY` in Render environment variables. Keep `DEVICE_AUTH_TOKEN` secret and identical between Render and the firmware. Do not commit real Wi-Fi credentials, API keys, or device tokens. The MAX4466 output must be wired to GPIO34 and the analog amplifier input must be driven from GPIO25 through the existing amplifier/audio wiring plan. The amplifier requires a verified regulated supply; do not use a capacitor as a voltage regulator.

## Parent device history and export

Parent-account users can call `GET /api/v1/parent/devices/{device_id}/history` for one unified, ownership-checked timeline across device events, GPS location points, SOS alerts, routine run states, mood check-ins and learning activity. Optional `from_date`, `to_date`, `event`, and `limit` query parameters filter the records. The parent portal now displays this history and exports filtered records as CSV or JSON. Raw microphone recordings and child voice transcripts are not stored in this history by default.

GPS points and event records only exist from the time the device/backend actually sent them; the update cannot reconstruct telemetry that was never uploaded. ESP32 Serial Monitor text also cannot be recovered unless firmware sends it to the backend.


## SOS SMS + physical button activity (updated)

- Parent account registration now collects an international-format mobile number (E.164, e.g. `+919876543210`). Existing parents can update it in Parent Portal → Emergency SMS destination.
- SOS notifications resolve recipients from the parent account linked to that device. `PARENT_PHONE_NUMBERS` remains an optional admin fallback.
- Configure `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, and `TWILIO_SMS_FROM` in Render. `TWILIO_SMS_FROM` must be a Twilio SMS-capable sender approved for the account/region. Do not put credentials in firmware or Git.
- Parent Portal shows whether a phone number and Twilio SMS sender are configured, and provides a **Send test SMS** action with the resulting provider status. A Twilio `sent` status means Twilio accepted the message; carrier delivery can still fail and should be checked in Twilio message logs.
- The streaming firmware sends a separate `device_event` for every physical DONE press. The backend records it as `done_button`, even if no scheduled routine is active. When a routine is active, the firmware additionally sends `routine_complete` and the backend records the routine completion/rejection separately.
- SOS is recorded in the event feed and SOS history. Notification failures are retained in the `notifications` table and retried when Twilio configuration is available.


## Hands-free SARA voice companion — implementation contract

SARA is intended to be a voice-first wearable companion, not a manual chat application. The child-facing target flow is:

1. The ESP32-side audio front end continuously monitors for the configured wake phrase (for example, “Hey SARA”).
2. After wake-word detection, the device captures a short mono PCM utterance and sends it using the authenticated `/ws/voice/{device_id}` protocol (`audio_start`, binary PCM frames, `audio_end`).
3. The backend transcribes/understands the utterance, applies parent conversation/learning controls, generates a short child-appropriate reply, and returns `voice_result` plus TTS `audio_start` / binary PCM / `audio_end`.
4. The wearable plays the response, then returns to its local wake-word listening state.
5. Independently, the backend scheduler announces parent/admin-assigned routines at their configured Asia/Kolkata times. Each occurrence has a unique routine run ID; the device must acknowledge only the active occurrence through the routine completion handshake.
6. SOS remains a separate physical-button event and must not depend on wake-word, network, transcription, or AI availability.

### Important release boundary

The backend supports authenticated, turn-based PCM audio transport and generated speech. Its current documented audio protocol starts processing after the device sends `audio_end`. The existing documented firmware flow is START-button push-to-talk; the backend cannot itself make the ESP32 continuously listen or detect “Hey SARA”.

**Do not mark hands-free wake-word operation as complete until the actual current ESP32 firmware implements and is tested for:**
- a local wake-word detector or a verified low-power voice-activity/wake phrase implementation compatible with the exact ESP32 board and microphone;
- capture beginning automatically after wake-word detection, without requiring START;
- automatic return to wake listening after TTS playback, with echo/feedback suppression so SARA does not wake herself;
- a bounded audio capture window and timeout, with a clear retry prompt when speech is not understood;
- preservation of GPS, SOS, DONE, routine-run deduplication, OLED status and the existing physical wiring;
- reconnect handling and tests proving scheduled announcements are delivered once, not repeated.

A MAX4466 is an analog microphone front end, not a wake-word recognition processor. Wake-word detection must run on the device (or on a suitable dedicated audio processor); a server-side change alone cannot provide always-listening activation. The exact firmware source and board configuration are required before changing this path.

### Existing backend behavior

- Parent/admin routines are scheduled server-side using `SARA_TIMEZONE=Asia/Kolkata`.
- Routine announcements are sent to the authenticated device socket and retained in the backend pending-command table when the device is disconnected.
- Child speech is handled as a turn: the server waits for `audio_end`, processes the bounded PCM buffer, then generates the reply and speech audio.
- Gemini is the primary configured AI/TTS path when available; OpenAI is the configured secondary provider when its API key is present.
- The parent voice room is an optional parent-side communication/monitoring interface. It is not the child's primary interface and is not required for the wearable to speak its scheduled reminders.
- A Render deployment being live confirms that the server build is deployed; it does not prove the ESP32 microphone, speaker, wake-word detector, or physical routine playback has passed hardware testing.


## Kokoro-82M speech generation (optional)

The voice pipeline can use a separately hosted Kokoro-82M service through an OpenAI-compatible `/v1/audio/speech` endpoint. This keeps the large ONNX/PyTorch model out of the free Render web service. Kokoro is attempted first when configured; if the service is unavailable or returns invalid audio, the backend automatically falls back to the existing Microsoft Edge TTS voice. The ESP32 output contract remains 24 kHz, mono, signed 16-bit PCM over WebSocket.

Set these Render environment variables:

| Variable | Example | Purpose |
| --- | --- | --- |
| `KOKORO_TTS_URL` | `https://YOUR-KOKORO-HOST/v1/audio/speech` | Full OpenAI-compatible speech endpoint; leave blank to keep Edge TTS |
| `KOKORO_TTS_API_KEY` | service secret | Optional bearer token, if your hosted service requires it |
| `KOKORO_TTS_MODEL` | `kokoro` | Model identifier accepted by the hosted service |
| `KOKORO_TTS_VOICE` | `af_heart` | Kokoro voice identifier; try `af_bella` as another female voice |

The endpoint must accept JSON fields `model`, `voice`, `input`, and `response_format=wav`, and return WAV audio. The backend validates WAV output and resamples it to 24 kHz mono signed 16-bit before streaming. A generic Hugging Face Space URL is not sufficient: use the actual compatible inference endpoint URL. Kokoro model hosting is a separate service and may require CPU/RAM resources; it is not running inside the ESP32 or automatically hosted by Render.

Kokoro's standard voice set does not provide a dedicated Indian-English voice. If the preferred voice accent is more important than the open model, keep the existing `en-IN-KavyaNeural` Edge fallback.
