# SARA AI V3 Phase 3 — integration notes

## What is included in this backend build

- FastAPI backend `main.py` upgraded to 4.2.0.
- Parent portal `static/parent.html` adds Companion controls, mood history and learning history.
- Parent-controlled switches are stored per paired device:
  - `conversation_enabled`
  - `learning_enabled`
  - `mood_enabled`
- Learning activity types: `maths`, `english`, `general_knowledge`, `story`, `quiz`.
- Learning levels: `easy`, `medium`, `challenge`.
- Mood labels: `happy`, `sad`, `tired`, `worried`, `angry`.
- Offline command phrase map: `hello`, `repeat`, `help`, `what next`, `water`, `study`, `stop`, `sos`.
- SOS local audio track is set to 32 to match `/MP3/0032.mp3`.
- New companion logs intentionally avoid storing raw child chat text and audio recordings.

## Firmware protocol to add to the existing authenticated WebSocket

The existing connection is `/ws/voice/{device_id}`. After the device sends its existing `device_auth` frame, it may send these JSON text frames:

```json
{"type":"companion_chat","message":"Hello Sara"}
{"type":"learning_request","activity":"maths","level":"easy","question":""}
{"type":"mood_checkin","mood":"happy"}
{"type":"offline_command","command":"water"}
```

The server returns the existing `sara_action` structure:

```json
{"type":"sara_action","action":"play_track","track":5,"text":"Time for a few sips of water!","source":"offline_command"}
```

The included replacement firmware implements the message paths. It should:
1. Parse the `sara_action` frame using its existing WebSocket message handler.
2. Show `text` on the OLED.
3. Play the returned local MP3 track using the existing DFPlayer serial connection.
4. Keep the SOS button path separate and highest priority.
5. Send `mood_checkin` only after the child voluntarily chooses a mood.
6. Send `learning_request` only when the child starts a learning activity.
7. Send `companion_chat` only when the child intentionally starts a conversation.

The backend also accepts `routine_received` and `routine_complete` exactly as in the existing routine protocol. Do not remove those handlers.

## Offline behavior boundary

The backend can provide Gemini AI responses only while the wearable has a network connection. Local DFPlayer MP3 playback and the new START-button shortcuts work without the network. Parent-created schedule firing still depends on the backend connection in this build; the firmware can continue a routine already received, but it does not yet cache and independently fire the complete parent timetable while offline. The `offline_command` message above is a command transport format; it is not by itself offline speech recognition.

The MAX4466 is an analog microphone. It provides an audio signal but does not recognize spoken words. To recognize spoken commands with no network, the ESP32 firmware needs a compatible on-device speech-recognition engine and enough RAM/flash, or a separate speech-recognition module. This cannot be safely selected without inspecting the exact current `.ino`, board variant and memory configuration.

DFPlayer Mini can play only files present on its SD card. Gemini-generated text/audio is not automatically playable through DFPlayer. This phase sends short text plus a chosen local MP3 fallback track.

## Validation performed

- Python source compiled successfully.
- All inline JavaScript blocks in the three HTML pages passed `node --check`.
- OpenAPI schema contains all four new companion API paths.
- Companion defaults, parent-owned settings routes and parent disable enforcement were exercised with a local test database.

The firmware source preserves the current target pin map, routine DONE handshake and SOS track 32, and adds offline START-button shortcuts. These are source-level/local checks, not a Render deployment, Arduino compile or physical hardware test.


## Agreed OLED and offline queue behavior

- OLED shows the current Sara response/status and a battery field only; GPS and sensor values are backend/dashboard telemetry.
- Battery shows `--%` until a safe battery-sense voltage divider is installed and configured. Never connect the LiPo directly to an ESP32 ADC input.
- DONE for an active routine is persisted in ESP32 Preferences and retried after WebSocket reconnect; the backend acknowledgement clears the active routine.
- SOS is persisted locally with a stable alert ID and remains queued until `sos_ack` is received.
- The full parent timetable is not independently executed offline in this phase.


## DFPlayer playback policy

The device must stay silent while idle. All MP3 playback is event-driven and one-shot. Track 1 is reserved for the one-time startup welcome; later PLAY_WELCOME/track-1 commands are ignored until the next reboot. Loop-all and single-track loop modes are disabled explicitly.
