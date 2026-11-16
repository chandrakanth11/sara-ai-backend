# Sara AI integrated routine scheduler (v2)

## What this version adds
- Parent dashboard to add, edit, pause, and delete routines.
- Daily schedule checking in Asia/Kolkata time.
- A due routine sends a structured `sara_action` WebSocket command to ESP32_001.
- Offline commands are queued in SQLite and sent when the device reconnects.
- Gemini chooses a short child-friendly reply and a local MP3 track number.
- ESP32 button events (`start`, `done`, `sos`) are handled by the backend.
- Dashboard chat sends the selected MP3 command to the wearable.

## Deploy
1. Replace the files in your GitHub repository with the contents of this folder.
2. Commit and push to `main`; Render should redeploy automatically.
3. In Render > sara-ai-backend > Environment, set `GEMINI_API_KEY`.
4. Keep `GEMINI_MODEL=gemini-3.8-flash`, `DEVICE_ID=ESP32_001`, `SARA_TIMEZONE=Asia/Kolkata`.
5. Test `/health`, then open `/` and create a routine one or two minutes ahead.
6. Keep the ESP32 online and confirm it receives a `sara_action` command.

## Firmware
The `firmware/Sara_AI_Final_integrated.ino` sketch is based on the uploaded Sara_AI_Final.ino and updated to:
- parse `type=sara_action`, `action=play_track`, `track`, and `text`;
- play the requested local track rather than always playing track 2 for every backend text;
- report START/DONE/SOS events to the backend. DONE and SOS replies are chosen by the backend.

Before upload, enter Wi-Fi credentials, ThingSpeak IDs/keys, and the Render hostname locally in the sketch. Never commit real secrets to GitHub.

## SD card naming
The firmware uses DFPlayer `playMp3Folder(n)`. Store files in a folder named `MP3` on the card:
- `/MP3/0001.mp3` welcome
- `/MP3/0002.mp3` general reminder
- `/MP3/0003.mp3` celebration
- `/MP3/0004.mp3` SOS sound
- `/MP3/0005.mp3` water
- `/MP3/0006.mp3` study
- `/MP3/0007.mp3` encouragement
- `/MP3/0008.mp3` retry

Routine track number is editable in the parent dashboard. Make sure the chosen number matches a real MP3 file on the card. Track number 0 means display-only.

## Important limitations
- MAX4466 + ADS1115 in this firmware is not speech-to-text. It measures sound level only. The current device cannot send spoken child speech to Gemini.
- DFPlayer Mini plays pre-recorded MP3 files only. Gemini's generated sentence is displayed on OLED/dashboard, while the selected prerecorded MP3 is played.
- The SOS button only logs an event and plays a local sound; no SMS, call, or guardian notification provider is connected. Do not rely on it as an emergency service.
- This starter dashboard has no parent login. Do not expose private child information or treat the public URL as secure.
- **Render free service storage is ephemeral.** The SQLite database in this starter can be lost on redeploy/restart. For durable routines and event history, attach a persistent Render disk (paid plan where available) or migrate to managed PostgreSQL before relying on it.
- Free Render instances may sleep. A sleeping service cannot run a precise reminder at the due time; keep the service active or use an always-on/paid host for dependable scheduling.
