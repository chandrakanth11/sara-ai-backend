# SARA AI V3 Phase 3 — device protocol (backend 4.3.0 + firmware V3)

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

## Limits (not hidden)
- No RTC: full power loss with no Wi-Fi and no GPS time pauses local scheduling. Routines due while powered off are not replayed.
- If a new routine starts while another is active, the new one takes over.
- An offline routine that expires without DONE is not reported to the backend.
- Offline speech recognition is not provided (analog mic, no on-device engine). DFPlayer plays SD-card MP3s only.
- Gemini replies need the network; they return text plus a local fallback track.
