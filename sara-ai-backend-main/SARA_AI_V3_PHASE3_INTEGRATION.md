# SARA AI V3 Phase 3 — device protocol (backend 4.4.0 + firmware V3 voice)

All frames use the authenticated WebSocket `/ws/voice/{device_id}`.

## Authentication
1. Device sends `{"type":"device_auth","device_id":"ESP32_001","token":"..."}`.
2. Backend replies `{"type":"auth_ack","server_epoch":<utc seconds>,"tz":"Asia/Kolkata"}`. The firmware treats the socket as authenticated **only after this frame**.
3. Backend immediately sends `schedule_sync`.

## Schedule sync (offline cache)
`{"type":"schedule_sync","routines":[{"id":3,"t":"07:30","m":127,"k":2,"n":"Brush teeth","p":"Time to brush"}]}`
`m` = weekday bitmask (bit0 = Monday ... bit6 = Sunday), `k` = MP3 track. Sent after auth and whenever a parent creates, edits or deletes a routine (pushed within ~5 s). The ESP32 stores up to 24 routines in flash.

## Occurrence identity and reminders
An occurrence is `(routine_id, scheduled_date)`. Online, the backend also assigns a `run_id`.
- Online: backend sends `sara_action` with `source:"schedule"`, `routine_id`, `run_id`, `scheduled_date`.
- Offline (clock trusted, device not authenticated): the ESP32 fires the cached routine itself with `run_id = 0`.
- The device never starts the same `(routine_id, date)` twice, so late backend deliveries after an offline run are ignored.
- Reminder policy is enforced **on the device**: play 1 immediately, play 2 once after 5 minutes if DONE was not pressed, then stop. The device reports `{"type":"routine_played","routine_id","scheduled_date","plays":1|2,"local":bool}`; the backend creates the run if it does not exist (`origin = device_offline`) and records `plays`.
- After each reminder finishes (DFPlayer BUSY pin), the device opens one 3-second listening window (online only).

## DONE and SOS (durable queue, duplicate-safe)
Each event has a unique `event_id` (`ESP32_001-<bootsalt>-<seq>`), stored in flash until acknowledged.
- DONE: `{"type":"routine_complete","event_id","routine_id","run_id","scheduled_date","offline"}` → `routine_complete_ack` with `completed`, `event_id`, `duplicate`.
- SOS: `{"type":"device_event","event":"sos","alert_id":<event_id>,...gps}` → `sos_ack` with `event_id`, `duplicate`.
- Backend dedupes DONE by `event_id` (table `device_events`) and SOS by `alert_id`. The device removes an event only on its ack and retries every ~8 s while connected.
- A DONE for an unknown/deleted routine is acknowledged with `completed:false` and dropped.

## Clock
Trusted from NTP (`IST-5:30`), else backend `server_epoch`, else GPS date/time. Local scheduling stays paused until one is available.

## Parent dashboard
Routine history now shows `Reminder played N/2`, `Started offline`, and `done offline, synced later`.

## Spoken conversation (voice in, voice out)
**Flow:** child speaks → ESP32 records (VAD, max 4 s, 8 kHz WAV) → binary WS frame → backend: Gemini hears + answers in one call → Gemini TTS → resampled to 16 kHz mono PCM → streamed back → MAX98357A amplifier speaks it.
- Device advertises `"audio":"i2s"` inside `device_auth`. Without it (or if TTS fails) the backend falls back to `sara_action` text + local MP3 track.
- Reply stream: `{"type":"audio_start","sample_rate":16000,"bytes":N,"text":"..."}`, then binary frames of 2048 bytes paced at real time (0.25 s lead), then `{"type":"audio_end"}`. `audio_stop` (server) and `audio_cancel` (device) interrupt.
- Triggers: automatic listening after a routine reminder, or DONE when no routine is active. After each reply Sara listens again for a follow-up (max 4 turns); silence ends the conversation.
- SOS cancels any speech on both sides. SOS audio stays the local MP3 (works with no network).
- Parent switches (chat / learning / mood) still apply. Raw audio and transcripts are never stored; a 3-turn context is kept in server memory only and expires after 10 minutes.
- Short replies are cached server-side to save latency and Gemini cost.

## Limits (not hidden)
- Spoken replies need Wi-Fi and the Gemini API. Offline, reminders and SOS use the SD-card MP3s only.
- Speech recognition quality depends on the MAX4466 analog mic and gain; expect misses in noise. An I2S MEMS mic (INMP441) would be a later upgrade.
- No RTC: full power loss with no Wi-Fi and no GPS time pauses local scheduling. Routines due while powered off are not replayed.
- If a new routine starts while another is active, the new one takes over.
- An offline routine that expires without DONE is not reported to the backend.
- Offline speech recognition is not provided (analog mic, no on-device engine). DFPlayer plays SD-card MP3s only.
- Gemini replies need the network; they return text plus a local fallback track.
