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
