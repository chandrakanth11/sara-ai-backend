# SARA AI / SARA Guardian

Single-service FastAPI deployment. The same Render service serves the admin dashboard, parent portal, ESP32 API, Gemini chat and TTS test endpoint.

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
- Phase 2 TTS endpoint (`POST /api/v1/tts/test`) returns generated WAV for PC testing; it does not yet stream generated TTS audio to the ESP32.
- The DFPlayer speaker wiring and existing ESP32 firmware are not changed by this backend update.


## Time-based routine completion (v4.1)

- Parent routine times are interpreted by the backend using `SARA_TIMEZONE`; keep this set to `Asia/Kolkata` for Indian Standard Time.
- At the scheduled IST minute, the backend creates one unique routine-run record and sends its routine ID, run ID, message and selected MP3 track to the wearable.
- The ESP32 plays that routine's selected local MP3 once. It persists the last played run ID so reconnects or restarts do not replay the same scheduled occurrence.
- The physical DONE button does not play a fixed MP3. It submits the active routine ID and run ID. The backend marks that exact occurrence completed and acknowledges it.
- After the acknowledgement, the wearable clears the active routine and waits for the next scheduled routine. Pressing DONE when no routine is active does nothing except show a status message.
- Parent Portal → Routine completion progress shows queued, delivered and completed routine occurrences.
- Routine MP3 files must exist on the SD card in `/MP3/` using four-digit names, e.g. track 6 is `/MP3/0006.mp3`.
- SOS remains a separate event and the ESP32 firmware in the companion update uses `/MP3/0032.mp3`.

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

The backend responds with the existing `sara_action` shape (`action`, `track`, `text`) so the existing DFPlayer command handler can be reused. Mood check-ins receive a `mood_ack` message. Keep the physical SOS button path separate and higher priority.

### Important hardware / offline limitation

The complete bundle includes the replacement ESP32 `.ino` firmware. It implements the companion message paths, OLED response/status display, routine completion handshake and local button shortcuts. The MAX4466 is an analog microphone, not an offline speech-recognition processor. True offline spoken keyword recognition requires a suitable on-device speech-recognition implementation/model or additional hardware. Existing local MP3 playback and physical buttons work offline.

DFPlayer Mini plays files stored on its SD card; it cannot directly play arbitrary Gemini-generated speech. This build sends a response text and a local MP3 track command. The separate Gemini TTS test endpoint is for PC/browser testing, not direct ESP32 DFPlayer playback.

### Child safety and privacy

Mood check-ins are voluntary and must not be treated as diagnosis or inferred automatically from voice. Keep SOS independent from Gemini availability. A child reporting danger, injury or fear should be directed to a trusted adult and the physical SOS path. Parent controls do not replace adult supervision. For production use, retain consent and data-retention controls and use persistent database storage.


## Firmware companion behavior

Use the replacement `SARA_AI_V3_PHASE3_FINAL.ino` supplied separately and also included in the complete build bundle. It preserves the current GPIO assignments, routine completion handshake, GPS/sensor telemetry and dedicated SOS button/track 32. The OLED is restricted to Sara response/status text and battery status; sensor and GPS readings remain on the backend/parent dashboard.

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
